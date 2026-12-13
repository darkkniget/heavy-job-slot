"""Core admission control, lease lifecycle, fair waiter queue, safe drain, and status snapshot."""

from __future__ import annotations

import math
import os
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

from heavy_job_slot._platform import (
    GIB, HostBoot, IdentityFn, MemoryReader, MemoryReading, ProcInfo, UnsupportedPlatformError,
    _finite_float, ensure_supported_platform, host_boot_identity, is_earlier_boot,
    judge_process, normalize_memory_reading, process_identity, read_memory,
    read_memory_diagnostic,
)
from heavy_job_slot._state import (
    _fsync_parent_dir, file_mutex, format_cli_command, parse_json_bytes,
    read_bytes_retry, read_json, resolve_dir, unlink_retry, write_bytes_atomic,
    write_json_atomic,
)

DEFAULT_FIRST_SEAT_MIN_FREE_GIB = 8.0
DEFAULT_SECOND_SEAT_MIN_FREE_GIB = 20.0
DEFAULT_FIRST_SEAT_MIN_FREE_BYTES = 8 * GIB
DEFAULT_SECOND_SEAT_MIN_FREE_BYTES = 20 * GIB
DEFAULT_LOCK_TTL_MINUTES = 90
DEFAULT_WAITER_TTL_MINUTES = 15
DEFAULT_LAUNCH_TIMEOUT_MINUTES = 5
MAX_TTL_MINUTES = 365 * 24 * 60  # 1 year upper bound prevents timedelta OverflowError
MAX_SEQ = (1 << 63) - 1
MAX_MONO_SECONDS = 1e15
DEFAULT_MAX_HOLDERS = 2
MAX_SEATS = 2
MUTEX_TIMEOUT_SECONDS = 10.0

LOCK_NAME = "heavy-slot.lock"
SEAT2_NAME = "heavy-slot.seat2.lock"
SEAT_NAMES = (LOCK_NAME, SEAT2_NAME)
MAX_NAME = "heavy-slot.max"
DRAIN_NAME = "heavy-slot.drain"
CONFIG_NAME = "heavy-slot.json"
MUTEX_NAME = "heavy-slot.mutex"
WAITERS_NAME = "heavy-slot.waiters.json"

ENV_MAX_SEATS = "HEAVY_SLOT_MAX_SEATS"
ENV_MIN_FREE_GIB = "HEAVY_SLOT_MIN_FREE_GIB"
ENV_SECOND_SEAT_MIN_FREE_GIB = "HEAVY_SLOT_SECOND_SEAT_MIN_FREE_GIB"
ENV_LOCK_TTL_MINUTES = "HEAVY_SLOT_LOCK_TTL_MINUTES"
ENV_WAITER_TTL_MINUTES = "HEAVY_SLOT_WAITER_TTL_MINUTES"
ENV_LAUNCH_TIMEOUT_MINUTES = "HEAVY_SLOT_LAUNCH_TIMEOUT_MINUTES"

EXIT_OK = 0
EXIT_NOT_HOLDER = 1
EXIT_USAGE = 2
EXIT_WAIT_BUSY = 75
EXIT_WAIT_MEMORY = 76
EXIT_CANNOT_CHECK = 77

MSG_BUSY = "The heavy-job slot is busy. Try again in a few minutes."
MSG_NO_MEMORY_READING = (
    "Cannot read available system memory. "
    "Do not start the heavy job; check host memory monitoring."
)
ASK_AGAIN = "You are in line. Ask again every 2 to 10 minutes."


@dataclass(frozen=True)
class SlotConfig:
    """Configurable floors, seat limit, and TTL thresholds."""
    first_seat_min_free_bytes: int = DEFAULT_FIRST_SEAT_MIN_FREE_BYTES
    second_seat_min_free_bytes: int = DEFAULT_SECOND_SEAT_MIN_FREE_BYTES
    max_seats: int = DEFAULT_MAX_HOLDERS
    lock_ttl_minutes: int = DEFAULT_LOCK_TTL_MINUTES
    waiter_ttl_minutes: int = DEFAULT_WAITER_TTL_MINUTES
    launch_timeout_minutes: int = DEFAULT_LAUNCH_TIMEOUT_MINUTES


@dataclass(frozen=True)
class AcquireResult:
    """Result of an ``acquire()`` call."""
    code: int
    message: str
    lease_id: str | None = None
    seat: int | None = None
    warning: str | None = None


@dataclass(frozen=True)
class ActionResult:
    """Result of a ``release()``, ``drain()``, ``resume()``, or ``repair_queue()`` call."""
    code: int
    message: str


@dataclass(frozen=True)
class SeatEval:
    """Evaluated state for one seat record."""
    state: str  # "free" | "held" | "stale" | "corrupt"
    why: str
    warning: str | None = None


# --------------------------------------------------------------------------- time & formatting


BootFn = Callable[[], HostBoot]
MonoFn = Callable[[], float]


def _now(now: datetime | None) -> datetime:
    if now is None:
        return datetime.now(timezone.utc)
    return now if now.tzinfo is not None else now.replace(tzinfo=timezone.utc)


def _mono(now: datetime | None, mono_fn: MonoFn | None) -> float | None:
    if mono_fn is not None:
        return float(mono_fn())
    return time.monotonic() if now is None else None


def _parse_iso(value: object) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=timezone.utc)


def _clock(value: object) -> str:
    parsed = _parse_iso(value)
    return parsed.astimezone().strftime("%H:%M") if parsed else "an unknown time"


def _age_minutes(record: object, when: datetime) -> int | None:
    acquired = _parse_iso(record.get("acquired_at")) if isinstance(record, dict) else None
    return None if acquired is None else max(0, int((when - acquired).total_seconds() // 60))


def _who(record: dict) -> str:
    return f"{record.get('agent') or 'an unknown agent'} ({record.get('job') or 'a job'})"


def _busy_text(record: dict, extra: str = "") -> str:
    since = _clock(record.get("acquired_at"))
    return f"The heavy-job slot is in use by {_who(record)} since {since}. {extra}{ASK_AGAIN}"


def _fmt_below_gib(avail_bytes: int, floor_bytes: int) -> str:
    free_gib, floor_gib = avail_bytes / GIB, floor_bytes / GIB
    if f"{free_gib:.1f}" == f"{floor_gib:.1f}":
        return f"{free_gib:.6f} GiB ({avail_bytes} bytes)"
    return f"{free_gib:.1f} GiB"


# --------------------------------------------------------------------------- config, max, drain


def _gib_to_bytes(value: object, name: str) -> int:
    if isinstance(value, bool):
        raise ValueError(f"{name} must be a non-negative number")
    if isinstance(value, str):
        stripped = value.strip()
        if stripped and stripped.lstrip("+-").isdigit():
            value = int(stripped)
    if isinstance(value, int):
        if value < 0 or value > 10**12:
            raise ValueError(f"{name} must be a finite non-negative number within bounds")
        return value * GIB
    try:
        num = float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"{name} must be a non-negative number") from exc
    if not math.isfinite(num) or num < 0 or num > 1e12 or not math.isfinite(num * GIB):
        raise ValueError(f"{name} must be a finite non-negative number")
    return int(round(num * GIB))


def _strict_int(value: object, name: str) -> int:
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    if isinstance(value, str):
        try:
            return int(value.strip())
        except ValueError as exc:
            raise ValueError(f"{name} must be an integer") from exc
    raise ValueError(f"{name} must be an integer")


def _parse_int(
    value: object, name: str, *, low: int, high: int, low_err: str, high_err: str | None = None
) -> int:
    num = _strict_int(value, name)
    if num < low:
        raise ValueError(f"{name} {low_err}")
    if num > high:
        raise ValueError(f"{name} {high_err or low_err}")
    return num


def _ttl_int(value: object, name: str) -> int:
    return _parse_int(
        value, name, low=1, high=MAX_TTL_MINUTES,
        low_err="must be positive", high_err=f"must be at most {MAX_TTL_MINUTES}",
    )


_CONFIG_SPEC: tuple[tuple[str, tuple[str, ...], str, Callable[[object, str], int]], ...] = (
    ("first_seat_min_free_bytes", ("first_seat_min_free_gib", "min_free_gib"),
     ENV_MIN_FREE_GIB, _gib_to_bytes),
    ("second_seat_min_free_bytes", ("second_seat_min_free_gib",),
     ENV_SECOND_SEAT_MIN_FREE_GIB, _gib_to_bytes),
    ("max_seats", ("max_seats",), ENV_MAX_SEATS,
     lambda val, name: _parse_int(val, name, low=0, high=2, low_err="must be 0, 1, or 2")),
    ("lock_ttl_minutes", ("lock_ttl_minutes",), ENV_LOCK_TTL_MINUTES, _ttl_int),
    ("waiter_ttl_minutes", ("waiter_ttl_minutes",), ENV_WAITER_TTL_MINUTES, _ttl_int),
    ("launch_timeout_minutes", ("launch_timeout_minutes",), ENV_LAUNCH_TIMEOUT_MINUTES, _ttl_int),
)


def load_config(folder: Path, override: SlotConfig | None = None) -> tuple[SlotConfig, str | None]:
    """Load config (``override`` > env > ``heavy-slot.json`` > defaults); fail closed on error."""
    if override is not None:
        return override, None
    values = dict(vars(SlotConfig()))
    cfg_path = folder / CONFIG_NAME
    doc = read_json(cfg_path)
    if doc is not None:
        cfg_err: str | None = None
        if doc.get("corrupt"):
            cfg_err = f"is unreadable or invalid ({doc.get('error')})"
        else:
            try:
                for attr, doc_keys, _env_key, parser in _CONFIG_SPEC:
                    for key in doc_keys:
                        if key in doc:
                            values[attr] = parser(doc[key], key)
                            break
            except ValueError as exc:
                cfg_err = f"is invalid ({exc})"
        if cfg_err is not None:
            return (
                SlotConfig(),
                f"Config file {cfg_path} {cfg_err}; fix or remove {cfg_path} (failing closed).",
            )
    try:
        for attr, _doc_keys, env_key, parser in _CONFIG_SPEC:
            raw = os.environ.get(env_key, "").strip()
            if raw:
                values[attr] = parser(raw, env_key)
    except ValueError as exc:
        return (
            SlotConfig(),
            f"Invalid environment configuration ({exc}); "
            "fix or unset the environment variable (failing closed).",
        )
    return SlotConfig(**values), None


def read_max(
    directory: str | Path | None = None, *, default_max: int = DEFAULT_MAX_HOLDERS
) -> tuple[int, str]:
    """Return ``(0 | 1 | 2, why)`` from ``heavy-slot.max``; unreadable/invalid fails closed to 1."""
    path = resolve_dir(directory) / MAX_NAME
    try:
        raw = read_bytes_retry(path, max_bytes=64)
    except FileNotFoundError:
        why = "the default" if default_max == DEFAULT_MAX_HOLDERS else (
            f"configured default ({default_max})"
        )
        return default_max, why
    except OSError:
        return 1, "heavy-slot.max could not be read; failing closed to 1 seat"
    try:
        text = raw.decode("utf-16" if raw.startswith((b"\xff\xfe", b"\xfe\xff")) else "utf-8-sig")
    except UnicodeDecodeError:
        return 1, "heavy-slot.max contains invalid text; failing closed to 1 seat"
    value = text.strip().strip("\x00").strip()
    if value == "0":
        return 0, "heavy-slot.max says 0 (draining)"
    if value in ("1", "2"):
        return int(value), f"heavy-slot.max says {value}"
    shown = "".join(ch for ch in value if ch.isprintable())[:20]
    return 1, (
        f"heavy-slot.max says '{shown}', which is not 0, 1, or 2, "
        "so only one heavy job at a time is allowed (failing closed)"
    )


def _is_nonempty_str(value: object) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _is_pos_int(value: object) -> bool:
    return not isinstance(value, bool) and isinstance(value, int) and value > 0


def _is_finite_num(value: object) -> bool:
    return (
        not isinstance(value, bool)
        and isinstance(value, (int, float))
        and _finite_float(value) is not None
    )


def read_drain(directory: str | Path | None = None) -> dict:
    """Read the persistent drain marker; any malformed/unreadable marker fails closed."""
    folder = resolve_dir(directory)
    doc = read_json(folder / DRAIN_NAME)
    if doc is None:
        return {"active": False, "reason": "", "since": None, "corrupt": False}
    err: str | None = None
    if doc.get("corrupt"):
        err = str(doc.get("error"))
    elif set(doc.keys()) != {"version", "draining", "reason", "since"}:
        err = "unexpected or missing fields"
    elif type(doc.get("version")) is not int or doc.get("version") != 2:
        err = "invalid 'version'"
    elif doc.get("draining") is not True:
        err = "'draining' must be true"
    elif not isinstance(doc.get("reason"), str):
        err = "invalid 'reason'"
    elif _parse_iso(doc.get("since")) is None:
        err = "invalid 'since'"
    if err is not None:
        resume_cmd = format_cli_command("resume", folder=folder)
        reason = f"drain marker is malformed ({err}); failing closed — run `{resume_cmd}` to clear"
        return {"active": True, "reason": reason, "since": None, "corrupt": True}
    return {"active": True, "reason": doc["reason"], "since": doc["since"], "corrupt": False}


# --------------------------------------------------------------------------- seat schema & state


def read_slot(directory: str | Path | None = None) -> dict | None:
    """Seat 1's raw record; None when free; ``{"corrupt": True, ...}`` when unreadable."""
    return read_json(resolve_dir(directory) / LOCK_NAME)


def read_seats(directory: str | Path | None = None) -> list[dict | None]:
    """[seat 1 record, seat 2 record]; each is None when that seat is free."""
    folder = resolve_dir(directory)
    return [read_json(folder / name) for name in SEAT_NAMES]


def validate_seat_record(record: object) -> tuple[bool, str]:
    """Validate that a parsed JSON seat record conforms to the expected schema."""
    if not isinstance(record, dict):
        return False, "seat record is not a JSON object"
    if record.get("corrupt"):
        return False, str(record.get("error") or "corrupt seat file")
    checks: tuple[tuple[tuple[str, ...], Callable[[object], bool], bool], ...] = (
        (("agent", "job", "lease_id"), _is_nonempty_str, True),
        (("acquired_at", "expires_at"), lambda val: _parse_iso(val) is not None, True),
        (("pid", "child_pid"), _is_pos_int, False),
        (("pid_started", "child_pid_started", "boot_time", "uptime_seconds", "acquired_mono"),
         _is_finite_num, False),
        (("pid_start_ticks", "child_pid_start_ticks"),
         lambda val: not isinstance(val, bool) and isinstance(val, int) and val >= 0, False),
        (("launching",), lambda val: isinstance(val, bool), False),
        (("consumed_waiter_id",), _is_nonempty_str, False),
        (("consumed_waiter_seq",), _is_pos_int, False),
        (("consumed_waiter_since",), lambda val: _parse_iso(val) is not None, False),
    )
    for keys, pred, required in checks:
        for key in keys:
            if key == "launching":
                if not isinstance(record.get("launching", False), bool):
                    return False, "invalid 'launching'"
                continue
            val = record.get(key)
            if (required or val is not None) and not pred(val):
                return False, f"{'missing or ' if required else ''}invalid '{key}'"
    return True, ""


def _is_launch_timeout_exceeded(
    record: dict, when: datetime, mono_now: float | None, launch_timeout_minutes: int
) -> bool:
    """Check launch warning threshold, preferring the in-lock monotonic clock over wall time."""
    acquired_mono = _finite_float(record.get("acquired_mono"))
    if mono_now is not None and acquired_mono is not None:
        return mono_now >= acquired_mono and (
            (mono_now - acquired_mono) >= float(launch_timeout_minutes) * 60.0
        )
    acquired = _parse_iso(record.get("acquired_at"))
    return acquired is not None and when >= acquired + timedelta(minutes=launch_timeout_minutes)


def slot_state(
    record: dict | None,
    now: datetime,
    *,
    identity_fn: IdentityFn = process_identity,
    boot: HostBoot | None = None,
    lock_ttl_minutes: int = DEFAULT_LOCK_TTL_MINUTES,
    launch_timeout_minutes: int = DEFAULT_LAUNCH_TIMEOUT_MINUTES,
    mono_now: float | None = None,
    folder: Path | None = None,
) -> SeatEval:
    """Evaluate one seat into ``free | held | stale | corrupt``.

    Live/unknown process-backed seats and orphaned launch reservations stay ``held`` until
    positive process exit, host reboot, or manual lease-based release.
    """
    if record is None:
        return SeatEval("free", "No heavy job is running.")
    ok, schema_err = validate_seat_record(record)
    if not ok:
        return SeatEval(
            "corrupt",
            f"The seat file is unreadable or schema-invalid ({schema_err}). "
            "Confirm the job has stopped before manually inspecting or repairing the seat file.",
        )
    rebooted, reboot_why = is_earlier_boot(record, boot)
    if rebooted:
        return SeatEval("stale", f"The seat is from an earlier boot ({reboot_why}).")

    holder, job = record["agent"].strip(), record["job"].strip()
    base_held = f"In use by {holder} ({job}) since {_clock(record.get('acquired_at'))}"
    expires = _parse_iso(record.get("expires_at"))
    assert expires is not None  # guaranteed by validate_seat_record
    raw_bid = record.get("boot_id")
    rec_boot_id = raw_bid if isinstance(raw_bid, str) and raw_bid else None

    tracked = [
        (record[key], record.get(f"{key}_started"), record.get(f"{key}_start_ticks"))
        for key in ("pid", "child_pid")
        if record.get(key) is not None
    ]
    if tracked:
        verdicts = [
            judge_process(pid, started, identity_fn, start_ticks=ticks, boot_id=rec_boot_id)
            for pid, started, ticks in tracked
        ]
        unattached = record.get("launching") is True and record.get("child_pid") is None
        thresh = f"{launch_timeout_minutes}-minute launch warning threshold"
        hold_tail = "seat remains held until host reboot or manual recovery"
        if unattached and all(verdict == "gone" for verdict, _ in verdicts):
            # Ambiguous crash between spawn and publishing child_pid: never free on timeout alone.
            cmd = format_cli_command(
                "release", holder, str(record["lease_id"]).strip(), folder=folder
            )
            confirm = f"{hold_tail} after confirming the job is no longer running: `{cmd}`."
            if _is_launch_timeout_exceeded(record, now, mono_now, launch_timeout_minutes):
                why = (
                    f"{base_held} (launcher exited during startup; "
                    f"child state unverified past {thresh})."
                )
                warn = (
                    f"Orphaned launch reservation for {holder} ({job}) has exceeded the {thresh} "
                    f"and its child process cannot be proven gone; {confirm}"
                )
            else:
                why = f"{base_held} (launcher exited during startup; child state unverified)."
                warn = (
                    f"Launcher for {holder} ({job}) exited before recording the child PID; "
                    f"{confirm}"
                )
            return SeatEval("held", why, warn)

        if any(verdict == "live" for verdict, _ in verdicts):
            warn = None
            if now >= expires:
                warn = (
                    f"{holder} ({job}) has held this seat for {_age_minutes(record, now)} minutes "
                    f"(over the {lock_ttl_minutes}-minute diagnostic threshold), "
                    "but its process is still alive; seat remains reserved."
                )
            return SeatEval("held", f"{base_held}.", warning=warn)

        unknowns = [why for verdict, why in verdicts if verdict == "unknown"]
        if unknowns:
            if unattached and _is_launch_timeout_exceeded(
                record, now, mono_now, launch_timeout_minutes
            ):
                cmd = format_cli_command(
                    "release", holder, str(record["lease_id"]).strip(), folder=folder
                )
                return SeatEval(
                    "held",
                    f"{base_held} (launcher identity unverified past {thresh}).",
                    warning=(
                        f"Cannot verify liveness for launch reservation of {holder} ({job}) past "
                        f"the {thresh} ({'; '.join(unknowns)}); {hold_tail}. Run `{cmd}` only "
                        "after you have checked yourself that the wrapper and the job are both "
                        "stopped."
                    ),
                )
            age_note = (
                f" and is past the {lock_ttl_minutes}-minute threshold" if now >= expires else ""
            )
            return SeatEval(
                "held", f"{base_held}.",
                warning=(
                    f"Cannot verify liveness for {holder} ({job}){age_note} "
                    f"({'; '.join(unknowns)}); seat remains reserved."
                ),
            )

        reasons = "; ".join(why for _, why in verdicts)
        return SeatEval("stale", f"The job that held the seat has ended ({reasons}).")

    # Timer-only lease (no PID recorded)
    if now >= expires:
        return SeatEval("stale", f"The timer-only lease expired after {lock_ttl_minutes} minutes.")
    return SeatEval("held", f"{base_held}.")


def _seat_views(
    folder: Path, when: datetime, cfg: SlotConfig,
    identity_fn: IdentityFn, boot: HostBoot | None, mono_now: float | None,
) -> list[dict]:
    views = []
    for number, name in enumerate(SEAT_NAMES, start=1):
        path = folder / name
        rec = read_json(path)
        ev = slot_state(
            rec, when, identity_fn=identity_fn, boot=boot, lock_ttl_minutes=cfg.lock_ttl_minutes,
            launch_timeout_minutes=cfg.launch_timeout_minutes, mono_now=mono_now, folder=folder,
        )
        agent = rec.get("agent") if isinstance(rec, dict) and ev.state != "corrupt" else None
        views.append({
            "seat": number, "path": path, "record": rec, "state": ev.state,
            "why": ev.why, "warning": ev.warning,
            "key": agent.strip().casefold() if isinstance(agent, str) else "",
        })
    return views


# --------------------------------------------------------------------------- fair queue


def _bounded_nonneg_float(value: object) -> float | None:
    if not _is_finite_num(value):
        return None
    num = float(value)  # type: ignore[arg-type]
    return num if 0.0 <= num <= MAX_MONO_SECONDS else None


def _is_bounded_seq(value: object) -> bool:
    return type(value) is int and 0 < value <= MAX_SEQ


def _waiter_sort_key(row: dict) -> tuple[int, str]:
    return int(row["seq"]), str(row.get("since") or "")


def _validate_waiters_doc(doc: dict) -> tuple[dict[str, dict], int, str | None]:
    """Strictly validate ``heavy-slot.waiters.json`` before any reboot discard or rewrite."""
    def _bad(msg: str) -> tuple[dict[str, dict], int, str]:
        return {}, 1, f"Waiters file {WAITERS_NAME} {msg}"

    def _bad_entry(who: object, detail: str) -> tuple[dict[str, dict], int, str]:
        return _bad(f"has a malformed entry for '{who}' ({detail}).")

    if not isinstance(doc, dict):
        return _bad("is schema-invalid (root must be an object).")
    if doc.get("corrupt"):
        return _bad(f"is unreadable or invalid ({doc.get('error')}).")
    if "version" in doc and (type(doc.get("version")) is not int or doc.get("version") != 2):
        return _bad("is schema-invalid (invalid 'version').")
    for field, check in (
        ("boot_id", _is_nonempty_str),
        ("boot_time", _is_finite_num),
        ("uptime_seconds", lambda val: _bounded_nonneg_float(val) is not None),
    ):
        if field in doc and doc[field] is not None and not check(doc[field]):
            return _bad(f"is schema-invalid (invalid '{field}').")

    rows = doc.get("waiters")
    if not isinstance(rows, dict):
        return _bad("is schema-invalid ('waiters' must be an object).")
    stored_next = doc.get("next_seq")
    if not _is_bounded_seq(stored_next):
        return _bad("is schema-invalid ('next_seq' must be a bounded positive integer).")

    validated: dict[str, dict] = {}
    seen_seqs: set[int] = set()
    max_seen_seq = 0
    for raw_key, row in rows.items():
        if not isinstance(row, dict):
            return _bad_entry(raw_key, "not an object")
        agent = row.get("agent")
        if not _is_nonempty_str(agent):
            return _bad_entry(raw_key, "invalid 'agent'")
        clean_agent = agent.strip()
        if _parse_iso(row.get("last_seen")) is None or _parse_iso(row.get("since")) is None:
            return _bad_entry(clean_agent, "invalid timestamps")
        seq_val = row.get("seq")
        if not _is_bounded_seq(seq_val):
            return _bad_entry(clean_agent, "invalid 'seq'")
        if seq_val in seen_seqs:
            return _bad(f"has duplicate sequence number {seq_val}.")
        seen_seqs.add(seq_val)
        max_seen_seq = max(max_seen_seq, seq_val)
        key = clean_agent.casefold()
        if key in validated:
            return _bad(f"has duplicate waiter entries for '{clean_agent}'.")

        for field, pred in (
            ("job", lambda val: isinstance(val, str)),
            ("last_seen_mono", lambda val: _bounded_nonneg_float(val) is not None),
            ("waiter_id", _is_nonempty_str),
            ("orig_seq", _is_bounded_seq),
        ):
            if row.get(field) is not None and not pred(row[field]):
                return _bad_entry(clean_agent, f"invalid '{field}'")

        entry: dict[str, object] = {
            "agent": clean_agent, "job": (row.get("job") or "a job").strip() or "a job",
            "seq": seq_val, "since": row["since"], "last_seen": row["last_seen"],
        }
        for opt_key, transform in (
            ("waiter_id", str.strip), ("orig_seq", int), ("last_seen_mono", float)
        ):
            if row.get(opt_key) is not None:
                entry[opt_key] = transform(row[opt_key])
        validated[key] = entry

    if stored_next <= max_seen_seq:
        return _bad("is schema-invalid ('next_seq' must exceed all waiter seq values).")
    return validated, stored_next, None


def _load_waiters(
    folder: Path, when: datetime, mono_now: float | None,
    boot: HostBoot | None, waiter_ttl_minutes: int,
) -> tuple[dict[str, dict], int, str | None]:
    """Validate and load live waiters; corrupt/malformed files fail closed before boot discard."""
    doc = read_json(folder / WAITERS_NAME)
    if doc is None:
        return {}, 1, None
    validated, stored_next, err = _validate_waiters_doc(doc)
    if err is not None:
        return {}, 1, err
    if is_earlier_boot(doc, boot)[0]:
        return {}, 1, None

    ttl_seconds = float(waiter_ttl_minutes) * 60.0
    ttl = timedelta(minutes=waiter_ttl_minutes)
    live: dict[str, dict] = {}
    for key, row in validated.items():
        row_mono = row.get("last_seen_mono")
        seen = _parse_iso(row.get("last_seen"))
        assert seen is not None  # guaranteed by _validate_waiters_doc
        if mono_now is not None and isinstance(row_mono, (int, float)):
            elapsed = mono_now - float(row_mono)
            if elapsed < -1.0 or elapsed > ttl_seconds:
                continue
        elif abs(when - seen) > ttl:
            continue
        live[key] = row
    return live, stored_next, None


def _boot_fields(boot: HostBoot | None) -> dict:
    if boot is None:
        return {}
    pairs = (("boot_id", boot.boot_id), ("boot_time", boot.boot_time),
             ("uptime_seconds", boot.uptime_seconds))
    return {key: val for key, val in pairs if val is not None}


def _save_waiters(
    folder: Path, waiters: dict[str, dict], next_seq: int, boot: HostBoot | None
) -> None:
    path = folder / WAITERS_NAME
    if not waiters:
        unlink_retry(path)
        return
    doc = {"version": 2, "next_seq": next_seq, "waiters": waiters, **_boot_fields(boot)}
    write_json_atomic(path, doc)


def _waiter_matches_consumed(row: dict, seat_record: dict) -> bool:
    """Return True only if ``row`` is the exact queue entry consumed by ``seat_record``."""
    if not isinstance(row, dict) or not isinstance(seat_record, dict):
        return False
    consumed_id = seat_record.get("consumed_waiter_id")
    if isinstance(consumed_id, str) and consumed_id:
        row_id = row.get("waiter_id")
        return isinstance(row_id, str) and row_id.strip() == consumed_id
    consumed_seq = seat_record.get("consumed_waiter_seq")
    if _is_pos_int(consumed_seq):
        seq_match = row.get("seq") == consumed_seq or row.get("orig_seq") == consumed_seq
        return seq_match and row.get("since") == seat_record.get("consumed_waiter_since")
    return False


def _reconcile_waiter_for_agent(
    folder: Path, agent_key: str, seat_record: dict | None = None
) -> str | None:
    """Validate waiters.json and remove only the leftover entry tied to ``seat_record``."""
    if seat_record is not None and (
        seat_record.get("consumed_waiter_id") is None
        and seat_record.get("consumed_waiter_seq") is None
    ):
        return None
    doc = read_json(folder / WAITERS_NAME)
    if doc is None:
        return None
    validated, _next_seq, err = _validate_waiters_doc(doc)
    if err is not None:
        return err
    remaining = {
        key: row for key, row in validated.items()
        if key != agent_key
        or (seat_record is not None and not _waiter_matches_consumed(row, seat_record))
    }
    if len(remaining) == len(validated):
        return None
    try:
        if not remaining:
            unlink_retry(folder / WAITERS_NAME)
        else:
            write_json_atomic(folder / WAITERS_NAME, {**doc, "waiters": remaining})
    except OSError:
        pass
    return None


def _note_waiter(
    waiters: dict[str, dict], next_seq: int, agent: str, job: str,
    when: datetime, mono_now: float | None,
) -> int:
    key, stamp = agent.casefold(), when.isoformat(timespec="microseconds")
    row = waiters.get(key)
    if row is None:
        if next_seq >= MAX_SEQ:
            # Compact live waiters 1..N in FIFO order, preserving waiter_id and orig_seq.
            ordered = sorted(waiters.values(), key=_waiter_sort_key)
            for new_seq, item in enumerate(ordered, start=1):
                old_seq = int(item["seq"])
                if old_seq != new_seq and "orig_seq" not in item:
                    item["orig_seq"] = old_seq
                item["seq"] = new_seq
            next_seq = len(ordered) + 1
        row = {
            "agent": agent, "job": job, "seq": next_seq,
            "waiter_id": uuid.uuid4().hex, "since": stamp, "last_seen": stamp,
        }
        waiters[key] = row
        next_seq += 1
    else:
        row["job"], row["last_seen"] = job, stamp
    if mono_now is not None:
        row["last_seen_mono"] = round(mono_now, 3)
    return next_seq


# --------------------------------------------------------------------------- acquire / release


def _locked_action(
    directory: str | Path | None,
    mutex_fn: Callable,
    err_prefix: str | Callable[[Path], str],
    body: Callable[[Path], object],
    *,
    resolved_folder: Path | None = None,
) -> object:
    """Run a mutex-guarded state action with uniform platform, lock, and I/O error handling."""
    if resolved_folder is None:
        try:
            ensure_supported_platform()
        except UnsupportedPlatformError as exc:
            return ActionResult(EXIT_USAGE, str(exc))
        folder = resolve_dir(directory)
    else:
        folder = resolved_folder
    try:
        with mutex_fn(folder / MUTEX_NAME, timeout=MUTEX_TIMEOUT_SECONDS):
            return body(folder)
    except TimeoutError:
        return ActionResult(EXIT_WAIT_BUSY, MSG_BUSY)
    except OSError as exc:
        prefix = err_prefix(folder) if callable(err_prefix) else err_prefix
        return ActionResult(EXIT_CANNOT_CHECK, f"{prefix}: {exc}")


def acquire(
    agent: str, job: str, *,
    directory: str | Path | None = None, pid: int | None = None,
    pid_started: float | None = None, pid_start_ticks: int | None = None,
    launching: bool = False, now: datetime | None = None,
    mono_fn: MonoFn | None = None, mem_fn: MemoryReader | None = None,
    identity_fn: IdentityFn = process_identity, boot_fn: BootFn = host_boot_identity,
    mutex_fn: Callable = file_mutex, config: SlotConfig | None = None,
) -> AcquireResult:
    """Attempt to acquire a heavy-job seat. Returns ``AcquireResult``."""
    clean_agent = str(agent).strip() if agent is not None else ""
    clean_job = str(job).strip() if job is not None else ""
    for bad, msg in (
        (not clean_agent, "Agent name must not be empty."),
        (not clean_job, "Job name must not be empty."),
        (pid is not None and not _is_pos_int(pid), "PID must be a positive integer."),
    ):
        if bad:
            return AcquireResult(EXIT_USAGE, msg)

    folder, me = resolve_dir(directory), clean_agent.casefold()
    resolved_started, resolved_ticks = pid_started, pid_start_ticks
    try:
        ensure_supported_platform()
        if pid is not None and resolved_started is None and resolved_ticks is None:
            pinfo = identity_fn(pid)
            if pinfo.state == "gone":
                return AcquireResult(EXIT_USAGE, f"Process {pid} is not running ({pinfo.detail}).")
            resolved_started, resolved_ticks = pinfo.started, pinfo.start_ticks
    except UnsupportedPlatformError as exc:
        return AcquireResult(EXIT_USAGE, str(exc))

    committed = False
    warnings_list: list[str] = []
    try:
        with mutex_fn(folder / MUTEX_NAME, timeout=MUTEX_TIMEOUT_SECONDS):
            # Sample clocks and boot/uptime INSIDE the mutex so pre-lock samples never evict seats.
            try:
                boot = boot_fn()
            except UnsupportedPlatformError as exc:
                return AcquireResult(EXIT_USAGE, str(exc))
            when, mono_now = _now(now), _mono(now, mono_fn)
            cfg, cfg_err = load_config(folder, config)
            if cfg_err is not None:
                return AcquireResult(EXIT_CANNOT_CHECK, cfg_err)
            drain_info = read_drain(folder)
            max_val, max_why = read_max(folder, default_max=cfg.max_seats)
            max_holders = min(max_val, MAX_SEATS)
            seats = _seat_views(folder, when, cfg, identity_fn, boot, mono_now)
            waiters, next_seq, waiters_err = _load_waiters(
                folder, when, mono_now, boot, cfg.waiter_ttl_minutes
            )

            def _wait(
                code: int, msg: str | Callable[[], str], *, enqueue: bool = True
            ) -> AcquireResult:
                nonlocal next_seq
                if enqueue:
                    next_seq = _note_waiter(
                        waiters, next_seq, clean_agent, clean_job, when, mono_now
                    )
                    _save_waiters(folder, waiters, next_seq, boot)
                return AcquireResult(code, msg() if callable(msg) else msg)

            if drain_info["active"] or max_holders == 0:
                reason = drain_info["reason"] or max_why
                detail = f" ({reason})" if reason else ""
                # Refresh existing waiter so it does not silently expire during a short drain.
                return _wait(
                    EXIT_WAIT_BUSY,
                    f"The heavy-job slot is draining{detail}. "
                    "No new heavy jobs may start right now.",
                    enqueue=(waiters_err is None and me in waiters),
                )
            corrupt_seats = [seat for seat in seats if seat["state"] == "corrupt"]
            if corrupt_seats:
                affected = ", ".join(
                    f"seat {seat['seat']} ({seat['path'].name})" for seat in corrupt_seats
                )
                return AcquireResult(
                    EXIT_CANNOT_CHECK,
                    f"Cannot safely admit a job because {affected} is unreadable or invalid: "
                    f"{corrupt_seats[0]['why']}",
                )
            if waiters_err is not None:
                repair_cmd = format_cli_command("repair-queue", folder=folder)
                return AcquireResult(
                    EXIT_CANNOT_CHECK,
                    f"Cannot safely admit a job because the waiter queue at "
                    f"{folder / WAITERS_NAME} is unreadable or invalid: {waiters_err} "
                    f"Run `{repair_cmd}` to back up the damaged file and reset to an empty queue "
                    "(this clears prior FIFO wait order).",
                )
            for seat in seats:
                key, rec = seat["key"], seat.get("record")
                if seat["state"] == "stale" and key in waiters and isinstance(rec, dict):
                    if _waiter_matches_consumed(waiters[key], rec):
                        waiters.pop(key, None)
            live = [seat for seat in seats if seat["state"] == "held"]
            mine = next((seat for seat in live if seat["key"] == me), None)
            if mine is not None:
                warn_suffix = f" Warning: {mine['warning']}" if mine.get("warning") else ""
                return AcquireResult(
                    EXIT_WAIT_BUSY,
                    f"You already hold seat {mine['seat']} for {mine['record']['job']} "
                    f"(one seat per agent). Release it before starting another heavy job."
                    f"{warn_suffix}",
                )
            # Read memory INSIDE the mutex right before admission, compared in exact bytes.
            try:
                reading, mem_err = read_memory_diagnostic(mem_fn)
            except UnsupportedPlatformError as exc:
                return AcquireResult(EXIT_USAGE, str(exc))
            if reading is None:
                return _wait(EXIT_CANNOT_CHECK, mem_err or MSG_NO_MEMORY_READING)
            free_gib, total_gib = reading.avail_bytes / GIB, reading.total_bytes / GIB
            if reading.avail_bytes < cfg.first_seat_min_free_bytes:
                def _low_mem_msg() -> str:
                    floor_gib = cfg.first_seat_min_free_bytes / GIB
                    shown = _fmt_below_gib(reading.avail_bytes, cfg.first_seat_min_free_bytes)
                    return (
                        f"Only {shown} of {total_gib:.0f} GiB memory is free. "
                        f"A heavy job needs {floor_gib:.0f} GiB. Wait and try again."
                    )

                return _wait(EXIT_WAIT_MEMORY, _low_mem_msg)
            if len(live) >= max_holders:
                def _busy_msg() -> str:
                    seat_warns = [str(seat["warning"]) for seat in live if seat.get("warning")]
                    warn_suffix = f" Warning: {' '.join(seat_warns)}" if seat_warns else ""
                    if len(live) == 1:
                        return f"{_busy_text(live[0]['record'])}{warn_suffix}"
                    one, two = live[0]["record"], live[1]["record"]
                    return (
                        f"Both heavy-job seats are in use: {_who(one)} since "
                        f"{_clock(one.get('acquired_at'))} and {_who(two)} since "
                        f"{_clock(two.get('acquired_at'))}. {ASK_AGAIN}{warn_suffix}"
                    )

                return _wait(EXIT_WAIT_BUSY, _busy_msg)
            skip_keys = frozenset(seat["key"] for seat in live if seat["key"])
            first = min(
                (row for key, row in waiters.items() if key not in skip_keys),
                key=_waiter_sort_key, default=None,
            )
            if first is not None and str(first["agent"]).casefold() != me:
                return _wait(
                    EXIT_WAIT_BUSY,
                    lambda: (
                        f"{'The slot' if not live else 'The second heavy-job seat'} is free, "
                        f"but it is {first['agent']}'s turn ({first.get('job') or 'a job'}, "
                        f"waiting since {_clock(first.get('since'))}). {ASK_AGAIN}"
                    ),
                )
            if live and reading.avail_bytes < cfg.second_seat_min_free_bytes:
                return _wait(
                    EXIT_WAIT_BUSY,
                    lambda: _busy_text(
                        live[0]["record"],
                        "A second heavy job may start only when "
                        f"{cfg.second_seat_min_free_bytes / GIB:.0f} GiB of memory is free; now "
                        f"{_fmt_below_gib(reading.avail_bytes, cfg.second_seat_min_free_bytes)} "
                        f"of {total_gib:.0f} GiB is free. ",
                    ),
                )

            target = next(seat for seat in seats if seat["state"] != "held")
            lease_id = uuid.uuid4().hex
            consumed_row = waiters.get(me)
            expires_at = when + timedelta(minutes=cfg.lock_ttl_minutes)
            doc: dict[str, object] = {
                "version": 2, "lease_id": lease_id, "agent": clean_agent, "job": clean_job,
                "pid": pid, "pid_started": resolved_started, "pid_start_ticks": resolved_ticks,
                "child_pid": None, "child_pid_started": None, "child_pid_start_ticks": None,
                "launching": bool(launching), **_boot_fields(boot),
                "acquired_at": when.isoformat(timespec="microseconds"),
                "expires_at": expires_at.isoformat(timespec="microseconds"),
            }
            if consumed_row is not None:
                if consumed_row.get("waiter_id"):
                    doc["consumed_waiter_id"] = consumed_row["waiter_id"]
                doc["consumed_waiter_seq"] = consumed_row["seq"]
                doc["consumed_waiter_since"] = consumed_row["since"]
            if mono_now is not None:
                doc["acquired_mono"] = round(mono_now, 3)
            # Write seat durably BEFORE popping waiter so write failure never loses queue place.
            write_json_atomic(target["path"], doc)
            committed = True
            # Seat is committed: cleanup or unlock failure must NEVER hide the lease ID.
            if target["state"] == "stale" and target.get("warning"):
                warnings_list.append(f"Warning: {target['warning']}")
            if launching and (boot is None or not boot.boot_id):
                warnings_list.append(
                    "Warning: reliable host boot_id evidence was unavailable while creating this "
                    "launch reservation; if the launcher exits before recording the child PID, "
                    "the seat will remain held until host reboot or manual lease-based release."
                )
            if me in waiters:
                waiters.pop(me, None)
                try:
                    _save_waiters(folder, waiters, next_seq, boot)
                except OSError as exc:
                    warnings_list.append(
                        f"Warning: seat {target['seat']} is held, "
                        f"but waiter queue cleanup failed ({exc})."
                    )
    except (TimeoutError, OSError) as exc:
        is_timeout = isinstance(exc, TimeoutError)
        if not committed:
            return (
                AcquireResult(EXIT_WAIT_BUSY, MSG_BUSY) if is_timeout
                else AcquireResult(EXIT_CANNOT_CHECK, f"Could not update slot state: {exc}")
            )
        verb = "timed out" if is_timeout else "failed"
        warnings_list.append(
            f"Warning: seat {target['seat']} is held, "
            f"but releasing the state mutex {verb} ({exc})."
        )

    cleanup_warning = " ".join(warnings_list) if warnings_list else None
    took_over = " (the old holder had finished)" if target["state"] == "stale" else ""
    beside = f", next to {_who(live[0]['record'])}" if live else ""
    message = (
        f"You have seat {target['seat']} of the heavy-job slot for {clean_job}"
        f"{took_over}{beside}. Lease ID: {lease_id}. Free memory: {free_gib:.1f} GiB. "
        "Release it with your lease ID when the job ends."
    )
    if cleanup_warning:
        message = f"{message} {cleanup_warning}"
    return AcquireResult(
        EXIT_OK, message, lease_id=lease_id, seat=target["seat"], warning=cleanup_warning
    )


def attach_child(
    lease_id: str, child_pid: int, child_info: ProcInfo, *,
    directory: str | Path | None = None, mutex_fn: Callable = file_mutex,
) -> bool:
    """Record the spawned child process identity on an active lease and clear ``launching``."""
    folder = resolve_dir(directory)
    try:
        with mutex_fn(folder / MUTEX_NAME, timeout=MUTEX_TIMEOUT_SECONDS):
            for name in SEAT_NAMES:
                path = folder / name
                rec = read_json(path)
                if (
                    isinstance(rec, dict) and not rec.get("corrupt")
                    and rec.get("lease_id") == lease_id
                ):
                    rec.update(
                        child_pid=int(child_pid), child_pid_started=child_info.started,
                        child_pid_start_ticks=child_info.start_ticks, launching=False,
                    )
                    write_json_atomic(path, rec)
                    return True
    except (TimeoutError, OSError):
        return False
    return False


def release(
    agent: str, lease_id: str, *,
    directory: str | Path | None = None, mutex_fn: Callable = file_mutex,
) -> ActionResult:
    """Release a seat by matching ``agent`` (case-insensitive) and ``lease_id``."""
    clean_agent = str(agent).strip() if agent is not None else ""
    clean_lease = str(lease_id).strip() if lease_id is not None else ""
    if not clean_agent:
        return ActionResult(EXIT_USAGE, "Agent name must not be empty.")
    if not clean_lease:
        return ActionResult(EXIT_USAGE, "Lease ID is required to release a seat.")
    me = clean_agent.casefold()

    def _do(folder: Path) -> ActionResult:
        present = [
            (idx, folder / name, rec)
            for idx, name in enumerate(SEAT_NAMES, start=1)
            if (rec := read_json(folder / name)) is not None
        ]
        if not present:
            return ActionResult(EXIT_OK, "The heavy-job slot was already free.")
        matched, wrong_lease, has_corrupt = None, False, False
        for idx, path, rec in present:
            if not validate_seat_record(rec)[0]:
                has_corrupt = True
            elif rec["agent"].strip().casefold() == me:
                if rec["lease_id"].strip() == clean_lease:
                    matched = (idx, path, rec)
                    break
                wrong_lease = True
        if matched is not None:
            _idx, path, rec = matched
            unlink_retry(path)
            reconcile_err = _reconcile_waiter_for_agent(folder, me, rec)
            if reconcile_err is not None:
                repair_cmd = format_cli_command("repair-queue", folder=folder)
                return ActionResult(
                    EXIT_CANNOT_CHECK,
                    "Your heavy-job seat was released, but waiter queue reconciliation could not "
                    f"proceed: {reconcile_err} The damaged queue file was preserved at "
                    f"{folder / WAITERS_NAME}. Run `{repair_cmd}` to back it up and reset to an "
                    "empty queue (clears prior FIFO order).",
                )
            others = [item for item in present if item[1] != path]
            if not others:
                return ActionResult(EXIT_OK, "The heavy-job slot is free again.")
            other_idx, _other_path, other_rec = others[0]
            tail = (
                f"{_who(other_rec)} still has the other seat."
                if validate_seat_record(other_rec)[0]
                else f"Seat {other_idx} is unreadable and needs inspection."
            )
            return ActionResult(EXIT_OK, f"Your heavy-job seat is free again. {tail}")
        if wrong_lease:
            reason = f"Lease ID '{clean_lease}' does not match the active lease for {clean_agent}."
        elif has_corrupt:
            reason = (
                "No seat matched your lease ID, and a damaged seat file cannot be erased without "
                "matching lease ownership."
            )
        else:
            names = " and ".join(
                str(rec.get("agent") or "an unknown agent") for _idx, _path, rec in present
            )
            reason = f"The slot is held by {names}, not by your lease."
        return ActionResult(EXIT_NOT_HOLDER, f"{reason} Nothing changed.")

    return _locked_action(directory, mutex_fn, "Could not update slot state", _do)


# --------------------------------------------------------------------------- drain, resume, repair


def drain(
    reason: str = "", *, directory: str | Path | None = None,
    now: datetime | None = None, mono_fn: MonoFn | None = None,
    identity_fn: IdentityFn = process_identity, boot_fn: BootFn = host_boot_identity,
    mutex_fn: Callable = file_mutex, config: SlotConfig | None = None,
) -> ActionResult:
    """Stop new admissions atomically under the mutex; running jobs continue normally."""
    folder = resolve_dir(directory)
    try:
        ensure_supported_platform()
    except UnsupportedPlatformError as exc:
        return ActionResult(EXIT_USAGE, str(exc))
    clean_reason = str(reason or "").strip()

    def _do(resolved: Path) -> tuple[int, int] | ActionResult:
        try:
            boot = boot_fn()
        except UnsupportedPlatformError as exc:
            return ActionResult(EXIT_USAGE, str(exc))
        when, mono_now = _now(now), _mono(now, mono_fn)
        cfg, _cfg_err = load_config(resolved, config)
        doc = {
            "version": 2, "draining": True, "reason": clean_reason,
            "since": when.isoformat(timespec="seconds"),
        }
        write_json_atomic(resolved / DRAIN_NAME, doc)
        views = _seat_views(resolved, when, cfg, identity_fn, boot, mono_now)
        return (
            sum(1 for view in views if view["state"] == "held"),
            sum(1 for view in views if view["state"] == "corrupt"),
        )

    outcome = _locked_action(
        directory, mutex_fn, "Could not enable drain mode", _do, resolved_folder=folder
    )
    if isinstance(outcome, ActionResult):
        return outcome
    in_use, corrupt = outcome
    reason_text = f" ({clean_reason})" if clean_reason else ""
    if in_use == 0 and corrupt == 0:
        return ActionResult(
            EXIT_OK, f"Draining enabled{reason_text}. No heavy jobs are running (drained)."
        )
    parts = [
        text for count, text in (
            (in_use, f"{in_use} seat(s) still in use"),
            (corrupt, f"{corrupt} seat(s) unreadable"),
        ) if count
    ]
    return ActionResult(
        EXIT_OK,
        f"Draining enabled{reason_text}. No new heavy jobs will start; {', '.join(parts)} — "
        "running jobs will finish normally.",
    )


def resume(
    *, directory: str | Path | None = None,
    mutex_fn: Callable = file_mutex, config: SlotConfig | None = None,
) -> ActionResult:
    """Clear drain mode atomically under the mutex."""
    def _do(folder: Path) -> tuple[str | None, int, str]:
        cfg, cfg_err = load_config(folder, config)
        unlink_retry(folder / DRAIN_NAME)
        max_val, max_why = read_max(folder, default_max=cfg.max_seats)
        return cfg_err, max_val, max_why

    outcome = _locked_action(directory, mutex_fn, "Could not clear drain mode", _do)
    if isinstance(outcome, ActionResult):
        return outcome
    cfg_err, max_val, max_why = outcome
    if cfg_err is not None:
        tail = f"configuration is invalid so new admissions remain blocked ({cfg_err})."
    elif max_val == 0:
        tail = f"the effective cap is still 0 ({max_why}) so new admissions remain paused."
    else:
        return ActionResult(EXIT_OK, "Draining cleared. Heavy-job admissions resumed.")
    return ActionResult(EXIT_OK, f"Drain marker removed, but {tail}")


def repair_queue(
    *, directory: str | Path | None = None,
    now: datetime | None = None, mutex_fn: Callable = file_mutex,
) -> ActionResult:
    """Back up damaged ``heavy-slot.waiters.json`` and reset to empty; leave valid queues intact."""
    def _do(folder: Path) -> Path | ActionResult:
        waiters_path = folder / WAITERS_NAME
        when = _now(now)
        try:
            raw_bytes = read_bytes_retry(waiters_path)
        except FileNotFoundError:
            return ActionResult(
                EXIT_OK, f"No waiter queue file found at {waiters_path}; queue is already empty."
            )
        if _validate_waiters_doc(parse_json_bytes(raw_bytes))[2] is None:
            return ActionResult(
                EXIT_OK, f"Waiter queue at {waiters_path} is already valid; no changes made."
            )
        stamp = when.strftime("%Y%m%dT%H%M%SZ")
        backup_path = folder / f"{WAITERS_NAME}.corrupt-{stamp}.bak"
        if backup_path.exists():
            backup_path = folder / f"{WAITERS_NAME}.corrupt-{stamp}-{uuid.uuid4().hex[:6]}.bak"
        write_bytes_atomic(
            backup_path,
            raw_bytes,
            sync_dir=_fsync_parent_dir,
            replace_attempts=1,
            include_thread=False,
        )
        unlink_retry(waiters_path)
        _fsync_parent_dir(folder)
        return backup_path

    outcome = _locked_action(
        directory,
        mutex_fn,
        lambda folder: f"Could not repair waiter queue at {folder / WAITERS_NAME}",
        _do,
    )
    if isinstance(outcome, ActionResult):
        return outcome
    return ActionResult(
        EXIT_OK,
        f"Backed up damaged waiter queue to {outcome} and reset to an empty queue "
        "(prior FIFO wait order was cleared).",
    )


# --------------------------------------------------------------------------- consistent status


def _memory_fields(reading: object) -> dict[str, object]:
    def _gb(val: int | None) -> float | None:
        return round(val / GIB, 2) if val is not None else None

    avail, total = (reading.avail_bytes, reading.total_bytes) if reading else (None, None)
    c_avail = reading.commit_avail_bytes if reading else None
    c_total = reading.commit_total_bytes if reading else None
    return {
        "free_gb": _gb(avail), "total_gb": _gb(total),
        "free_bytes": avail, "total_bytes": total,
        "commit_free_gb": _gb(c_avail), "commit_total_gb": _gb(c_total),
        "commit_free_bytes": c_avail, "commit_total_bytes": c_total,
        "cgroup_free_bytes": reading.cgroup_avail_bytes if reading else None,
        "cgroup_limit_bytes": reading.cgroup_limit_bytes if reading else None,
    }


def status(
    *, directory: str | Path | None = None, now: datetime | None = None,
    mono_fn: MonoFn | None = None, mem_fn: MemoryReader | None = None,
    identity_fn: IdentityFn = process_identity, boot_fn: BootFn = host_boot_identity,
    mutex_fn: Callable | None = None, config: SlotConfig | None = None,
) -> dict:
    """Return a consistent mutex-scoped snapshot of seats, waiters, drain state, and memory."""
    folder = resolve_dir(directory)
    lock_fn = mutex_fn or file_mutex
    ensure_supported_platform()

    # Never fall back to an unlocked read that could report a false "drained" or "free" result.
    lock_exc: Exception | None = None
    try:
        with lock_fn(folder / MUTEX_NAME, timeout=min(2.0, MUTEX_TIMEOUT_SECONDS)):
            boot, when, mono_now = boot_fn(), _now(now), _mono(now, mono_fn)
            cfg, cfg_err = load_config(folder, config)
            views = _seat_views(folder, when, cfg, identity_fn, boot, mono_now)
            waiters, _next_seq, waiters_warn = _load_waiters(
                folder, when, mono_now, boot, cfg.waiter_ttl_minutes
            )
            waiting = sorted(waiters.values(), key=_waiter_sort_key)
            max_val, max_why = read_max(folder, default_max=cfg.max_seats)
            drain_info = read_drain(folder)
    except (TimeoutError, OSError) as exc:
        lock_exc = exc

    reading, mem_err = read_memory_diagnostic(mem_fn)
    memory_error = mem_err or (MSG_NO_MEMORY_READING if reading is None else None)
    mem_fields = _memory_fields(reading)
    if lock_exc is not None:
        warn = f"Could not lock slot state ({lock_exc}); seat and drain status are unknown."
        exit_code = EXIT_WAIT_BUSY if isinstance(lock_exc, TimeoutError) else EXIT_CANNOT_CHECK
        return {
            "state": "unknown", "why": warn, "snapshot_consistent": False,
            "exit_code": exit_code, "waiters": [], "holder": None, "age_minutes": None,
            **mem_fields,
            "seats": [], "seats_in_use": None, "max_holders": None,
            "max_why": "unknown (slot mutex unavailable)", "max_file": str(folder / MAX_NAME),
            "first_seat_min_free_gb": None, "second_seat_min_free_gb": None,
            "draining": None, "drain_reason": "", "drain_since": None, "drained": None,
            "drain_state": "unknown", "waiters_corrupt": None, "config_error": None,
            "memory_error": memory_error, "admissions_blocked": None,
            "warnings": [warn, *([mem_err] if mem_err else [])],
        }

    primary = min(views, key=lambda view: ("corrupt", "held", "stale", "free").index(view["state"]))
    record = primary["record"]
    max_holders = min(max_val, MAX_SEATS)
    seats_in_use = sum(1 for view in views if view["state"] == "held")
    has_corrupt = any(view["state"] == "corrupt" for view in views)
    draining = drain_info["active"] or max_holders == 0
    drained = draining and seats_in_use == 0 and not has_corrupt and not drain_info["corrupt"]

    warnings: list[str] = [cfg_err] if cfg_err else []
    if drain_info["corrupt"]:
        warnings.append(f"Drain file {DRAIN_NAME}: {drain_info['reason']}")
    if waiters_warn:
        repair_cmd = format_cli_command("repair-queue", folder=folder)
        warnings.append(
            f"{waiters_warn} Admissions are blocked; run `{repair_cmd}` to back up "
            f"{folder / WAITERS_NAME} and reset to an empty queue (clears prior FIFO order)."
        )
    if memory_error:
        warnings.append(memory_error)
    for view in views:
        if view["warning"]:
            warnings.append(f"Seat {view['seat']}: {view['warning']}")
        if view["state"] == "corrupt":
            warnings.append(f"Seat {view['seat']}: {view['why']}")

    return {
        "state": primary["state"], "why": primary["why"],
        "snapshot_consistent": True, "exit_code": EXIT_OK, "waiters": waiting,
        "holder": record if isinstance(record, dict) else None,
        "age_minutes": _age_minutes(record, when),
        **mem_fields,
        "seats": [
            {
                "seat": view["seat"], "state": view["state"], "why": view["why"],
                "warning": view["warning"],
                "holder": view["record"] if isinstance(view["record"], dict) else None,
                "age_minutes": _age_minutes(view["record"], when),
            }
            for view in views
        ],
        "seats_in_use": seats_in_use, "max_holders": max_holders, "max_why": max_why,
        "max_file": str(folder / MAX_NAME),
        "first_seat_min_free_gb": round(cfg.first_seat_min_free_bytes / GIB, 2),
        "second_seat_min_free_gb": round(cfg.second_seat_min_free_bytes / GIB, 2),
        "draining": draining,
        "drain_reason": drain_info["reason"] or (max_why if max_holders == 0 else ""),
        "drain_since": drain_info["since"], "drained": drained,
        "drain_state": "drained" if drained else ("draining" if draining else "open"),
        "waiters_corrupt": bool(waiters_warn), "config_error": bool(cfg_err),
        "memory_error": memory_error,
        "admissions_blocked": bool(
            cfg_err or has_corrupt or waiters_warn or draining or reading is None
        ),
        "warnings": warnings,
    }
