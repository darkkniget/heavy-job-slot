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
    GIB,
    HostBoot,
    IdentityFn,
    MemoryReader,
    MemoryReading,
    ProcInfo,
    UnsupportedPlatformError,
    ensure_supported_platform,
    host_boot_identity,
    is_earlier_boot,
    judge_process,
    normalize_memory_reading,
    process_identity,
    read_memory,
    read_memory_diagnostic,
)
from heavy_job_slot._state import (
    _fsync_parent_dir,
    file_mutex,
    format_cli_command,
    parse_json_bytes,
    read_bytes_retry,
    read_json,
    resolve_dir,
    unlink_retry,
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
    "Cannot read available system memory. Do not start the heavy job; check host memory monitoring."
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
    """Result of a ``release()``, ``drain()``, or ``resume()`` call."""

    code: int
    message: str


@dataclass(frozen=True)
class SeatEval:
    """Evaluated state for one seat record."""

    state: str  # "free" | "held" | "stale" | "corrupt"
    why: str
    warning: str | None = None


# --------------------------------------------------------------------------- time & formatting helpers


def _now(now: datetime | None) -> datetime:
    if now is None:
        return datetime.now(timezone.utc)
    return now if now.tzinfo is not None else now.replace(tzinfo=timezone.utc)


def _mono(now: datetime | None, mono_fn: Callable[[], float] | None) -> float | None:
    if mono_fn is not None:
        return float(mono_fn())
    if now is None:
        return time.monotonic()
    return None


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
    if acquired is None:
        return None
    return max(0, int((when - acquired).total_seconds() // 60))


def _who(record: dict) -> str:
    return f"{record.get('agent') or 'an unknown agent'} ({record.get('job') or 'a job'})"


def _busy_text(record: dict, extra: str = "") -> str:
    since = _clock(record.get("acquired_at"))
    return f"The heavy-job slot is in use by {_who(record)} since {since}. {extra}{ASK_AGAIN}"


def _fmt_gib(num_bytes: int) -> float:
    return num_bytes / GIB


def _fmt_below_gib(avail_bytes: int, floor_bytes: int) -> str:
    free_gib = avail_bytes / GIB
    floor_gib = floor_bytes / GIB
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
    if isinstance(value, (bool, float)):
        raise ValueError(f"{name} must be an integer")
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        try:
            return int(value.strip())
        except ValueError as exc:
            raise ValueError(f"{name} must be an integer") from exc
    raise ValueError(f"{name} must be an integer")


def _pos_int(value: object, name: str, *, max_value: int | None = None) -> int:
    num = _strict_int(value, name)
    if num <= 0:
        raise ValueError(f"{name} must be positive")
    if max_value is not None and num > max_value:
        raise ValueError(f"{name} must be at most {max_value}")
    return num


def _parse_max_seats(value: object, name: str) -> int:
    num = _strict_int(value, name)
    if num not in (0, 1, 2):
        raise ValueError(f"{name} must be 0, 1, or 2")
    return num


def load_config(folder: Path, override: SlotConfig | None = None) -> tuple[SlotConfig, str | None]:
    """Load config with precedence: explicit ``override`` > env vars > ``heavy-slot.json`` > defaults.

    Invalid or unreadable config fails closed by returning an error string.
    """
    if override is not None:
        return override, None

    first_bytes = DEFAULT_FIRST_SEAT_MIN_FREE_BYTES
    second_bytes = DEFAULT_SECOND_SEAT_MIN_FREE_BYTES
    max_seats = DEFAULT_MAX_HOLDERS
    lock_ttl = DEFAULT_LOCK_TTL_MINUTES
    waiter_ttl = DEFAULT_WAITER_TTL_MINUTES
    launch_timeout = DEFAULT_LAUNCH_TIMEOUT_MINUTES

    cfg_path = folder / CONFIG_NAME
    doc = read_json(cfg_path)
    if doc is not None:
        if doc.get("corrupt"):
            return (
                SlotConfig(),
                f"Config file {cfg_path} is unreadable or invalid ({doc.get('error')}); "
                f"fix or remove {cfg_path} (failing closed).",
            )
        try:
            if "first_seat_min_free_gib" in doc:
                first_bytes = _gib_to_bytes(doc["first_seat_min_free_gib"], "first_seat_min_free_gib")
            elif "min_free_gib" in doc:
                first_bytes = _gib_to_bytes(doc["min_free_gib"], "min_free_gib")
            if "second_seat_min_free_gib" in doc:
                second_bytes = _gib_to_bytes(doc["second_seat_min_free_gib"], "second_seat_min_free_gib")
            if "max_seats" in doc:
                max_seats = _parse_max_seats(doc["max_seats"], "max_seats")
            if "lock_ttl_minutes" in doc:
                lock_ttl = _pos_int(doc["lock_ttl_minutes"], "lock_ttl_minutes", max_value=MAX_TTL_MINUTES)
            if "waiter_ttl_minutes" in doc:
                waiter_ttl = _pos_int(doc["waiter_ttl_minutes"], "waiter_ttl_minutes", max_value=MAX_TTL_MINUTES)
            if "launch_timeout_minutes" in doc:
                launch_timeout = _pos_int(
                    doc["launch_timeout_minutes"], "launch_timeout_minutes", max_value=MAX_TTL_MINUTES
                )
        except ValueError as exc:
            return SlotConfig(), f"Config file {cfg_path} is invalid ({exc}); fix or remove {cfg_path} (failing closed)."

    try:
        env_first = os.environ.get(ENV_MIN_FREE_GIB, "").strip()
        if env_first:
            first_bytes = _gib_to_bytes(env_first, ENV_MIN_FREE_GIB)
        env_second = os.environ.get(ENV_SECOND_SEAT_MIN_FREE_GIB, "").strip()
        if env_second:
            second_bytes = _gib_to_bytes(env_second, ENV_SECOND_SEAT_MIN_FREE_GIB)
        env_max = os.environ.get(ENV_MAX_SEATS, "").strip()
        if env_max:
            max_seats = _parse_max_seats(env_max, ENV_MAX_SEATS)
        env_lock = os.environ.get(ENV_LOCK_TTL_MINUTES, "").strip()
        if env_lock:
            lock_ttl = _pos_int(env_lock, ENV_LOCK_TTL_MINUTES, max_value=MAX_TTL_MINUTES)
        env_waiter = os.environ.get(ENV_WAITER_TTL_MINUTES, "").strip()
        if env_waiter:
            waiter_ttl = _pos_int(env_waiter, ENV_WAITER_TTL_MINUTES, max_value=MAX_TTL_MINUTES)
        env_launch = os.environ.get(ENV_LAUNCH_TIMEOUT_MINUTES, "").strip()
        if env_launch:
            launch_timeout = _pos_int(env_launch, ENV_LAUNCH_TIMEOUT_MINUTES, max_value=MAX_TTL_MINUTES)
    except ValueError as exc:
        return (
            SlotConfig(),
            f"Invalid environment configuration ({exc}); fix or unset the environment variable (failing closed).",
        )

    return (
        SlotConfig(
            first_seat_min_free_bytes=first_bytes,
            second_seat_min_free_bytes=second_bytes,
            max_seats=max_seats,
            lock_ttl_minutes=lock_ttl,
            waiter_ttl_minutes=waiter_ttl,
            launch_timeout_minutes=launch_timeout,
        ),
        None,
    )


def read_max(directory: str | Path | None = None, *, default_max: int = DEFAULT_MAX_HOLDERS) -> tuple[int, str]:
    """Return ``(0 | 1 | 2, plain-English why)`` from ``heavy-slot.max``.

    Missing file -> ``default_max``.
    Unreadable existing file or unexpected content -> fails CLOSED to ``1`` (never open to ``2``).
    ``0`` means draining (no new admissions).
    """
    path = resolve_dir(directory) / MAX_NAME
    try:
        raw = read_bytes_retry(path, max_bytes=64)
    except FileNotFoundError:
        return default_max, "the default" if default_max == DEFAULT_MAX_HOLDERS else f"configured default ({default_max})"
    except OSError:
        return 1, "heavy-slot.max could not be read; failing closed to 1 seat"
    try:
        text = raw.decode("utf-16") if raw.startswith((b"\xff\xfe", b"\xfe\xff")) else raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        return 1, "heavy-slot.max contains invalid text; failing closed to 1 seat"
    value = text.strip().strip("\x00").strip()
    if value == "0":
        return 0, "heavy-slot.max says 0 (draining)"
    if value in ("1", "2"):
        return int(value), f"heavy-slot.max says {value}"
    shown = "".join(ch for ch in value if ch.isprintable())[:20]
    return 1, (
        f"heavy-slot.max says '{shown}', which is not 0, 1, or 2, so only one heavy job at a time is allowed "
        "(failing closed)"
    )


def _validate_drain_doc(doc: dict) -> tuple[bool, str]:
    """Validate that a drain marker matches the exact schema written by ``drain()``."""
    expected_keys = {"version", "draining", "reason", "since"}
    if set(doc.keys()) != expected_keys:
        return False, "unexpected or missing fields"
    version = doc.get("version")
    if type(version) is not int or version != 2:
        return False, "invalid 'version'"
    if doc.get("draining") is not True:
        return False, "'draining' must be true"
    if not isinstance(doc.get("reason"), str):
        return False, "invalid 'reason'"
    if _parse_iso(doc.get("since")) is None:
        return False, "invalid 'since'"
    return True, ""


def read_drain(directory: str | Path | None = None) -> dict:
    """Read the persistent drain marker; any existing malformed/unreadable marker fails closed as draining."""
    folder = resolve_dir(directory)
    path = folder / DRAIN_NAME
    doc = read_json(path)
    if doc is None:
        return {"active": False, "reason": "", "since": None, "corrupt": False}
    resume_cmd = format_cli_command("resume", folder=folder)
    if doc.get("corrupt"):
        return {
            "active": True,
            "reason": f"drain marker is malformed ({doc.get('error')}); failing closed — run `{resume_cmd}` to clear",
            "since": None,
            "corrupt": True,
        }
    ok, err = _validate_drain_doc(doc)
    if not ok:
        return {
            "active": True,
            "reason": f"drain marker is malformed ({err}); failing closed — run `{resume_cmd}` to clear",
            "since": None,
            "corrupt": True,
        }
    return {
        "active": True,
        "reason": doc["reason"],
        "since": doc["since"],
        "corrupt": False,
    }


# --------------------------------------------------------------------------- seat schema & state


def read_slot(directory: str | Path | None = None) -> dict | None:
    """Seat 1's raw record; None when seat 1 is free; ``{"corrupt": True, ...}`` when unreadable."""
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
    agent = record.get("agent")
    if not isinstance(agent, str) or not agent.strip():
        return False, "missing or invalid 'agent'"
    job = record.get("job")
    if not isinstance(job, str) or not job.strip():
        return False, "missing or invalid 'job'"
    lease_id = record.get("lease_id")
    if not isinstance(lease_id, str) or not lease_id.strip():
        return False, "missing or invalid 'lease_id'"
    if _parse_iso(record.get("acquired_at")) is None:
        return False, "missing or invalid 'acquired_at'"
    if _parse_iso(record.get("expires_at")) is None:
        return False, "missing or invalid 'expires_at'"
    for pid_key in ("pid", "child_pid"):
        val = record.get(pid_key)
        if val is not None and (isinstance(val, bool) or not isinstance(val, int) or val <= 0):
            return False, f"invalid '{pid_key}'"
    for num_key in ("pid_started", "child_pid_started", "boot_time", "uptime_seconds", "acquired_mono"):
        val = record.get(num_key)
        if val is not None:
            if isinstance(val, bool) or not isinstance(val, (int, float)) or _finite_float(val) is None:
                return False, f"invalid '{num_key}'"
    for tick_key in ("pid_start_ticks", "child_pid_start_ticks"):
        val = record.get(tick_key)
        if val is not None and (isinstance(val, bool) or not isinstance(val, int) or val < 0):
            return False, f"invalid '{tick_key}'"
    launching = record.get("launching", False)
    if not isinstance(launching, bool):
        return False, "invalid 'launching'"
    consumed_id = record.get("consumed_waiter_id")
    if consumed_id is not None and (not isinstance(consumed_id, str) or not consumed_id.strip()):
        return False, "invalid 'consumed_waiter_id'"
    consumed_seq = record.get("consumed_waiter_seq")
    if consumed_seq is not None and (isinstance(consumed_seq, bool) or not isinstance(consumed_seq, int) or consumed_seq <= 0):
        return False, "invalid 'consumed_waiter_seq'"
    consumed_since = record.get("consumed_waiter_since")
    if consumed_since is not None and _parse_iso(consumed_since) is None:
        return False, "invalid 'consumed_waiter_since'"
    return True, ""


def _is_launch_timeout_exceeded(
    record: dict,
    when: datetime,
    mono_now: float | None,
    launch_timeout_minutes: int,
) -> bool:
    """Evaluate whether a launch reservation has exceeded the launch warning threshold.

    Prefers the boot-scoped monotonic clock sampled inside the mutex so wall-clock jumps
    cannot trigger false warnings or cause acquire/drain/status to disagree.
    """
    acquired_mono = _finite_float(record.get("acquired_mono"))
    if mono_now is not None and acquired_mono is not None:
        if mono_now < acquired_mono:
            return False
        return (mono_now - acquired_mono) >= float(launch_timeout_minutes) * 60.0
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
    """Evaluate one seat record into ``free | held | stale | corrupt``.

    Rules:
    - Corrupt / schema-invalid records fail closed as ``corrupt`` (never silently overwritten).
    - A host reboot positively invalidates any seat from an earlier boot (``stale``).
    - Process-backed leases stay ``held`` as long as ANY recorded process (wrapper or child)
      is ``live`` or ``unknown`` — even past 90 minutes (which becomes a diagnostic warning).
    - An orphaned launch reservation (wrapper gone before recording child PID) NEVER frees on a
      timeout alone because the child process cannot be proven gone; it stays ``held`` until a
      positive host reboot or manual lease-based release. Crossing ``launch_timeout_minutes``
      escalates the warning with the exact lease-based recovery command.
    - Only positively ``gone`` processes (or a rebooted host) make a process-backed seat ``stale``.
    - Timer-only leases (no PID recorded) expire at ``expires_at`` (or on reboot).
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

    holder = record["agent"].strip()
    job = record["job"].strip()
    since = _clock(record.get("acquired_at"))
    expires = _parse_iso(record.get("expires_at"))
    assert expires is not None  # guaranteed by validate_seat_record
    rec_boot_id = record.get("boot_id") if isinstance(record.get("boot_id"), str) and record.get("boot_id") else None

    tracked: list[tuple[str, int, object, object]] = []
    if record.get("pid") is not None:
        tracked.append(("wrapper", record["pid"], record.get("pid_started"), record.get("pid_start_ticks")))
    if record.get("child_pid") is not None:
        tracked.append(("child", record["child_pid"], record.get("child_pid_started"), record.get("child_pid_start_ticks")))

    if tracked:
        verdicts = [
            judge_process(pid, started, identity_fn, start_ticks=ticks, boot_id=rec_boot_id)
            for _role, pid, started, ticks in tracked
        ]
        # Ambiguous crash between spawning child and publishing child_pid:
        # never free on a timeout alone because the unrecorded child may still be running.
        if record.get("launching") is True and record.get("child_pid") is None:
            if all(v == "gone" for v, _ in verdicts):
                recovery_cmd = format_cli_command("release", holder, str(record["lease_id"]).strip(), folder=folder)
                launch_exceeded = _is_launch_timeout_exceeded(record, now, mono_now, launch_timeout_minutes)
                if launch_exceeded:
                    return SeatEval(
                        "held",
                        f"In use by {holder} ({job}) since {since} "
                        f"(launcher exited during startup; child state unverified past {launch_timeout_minutes}-minute "
                        "launch warning threshold).",
                        warning=(
                            f"Orphaned launch reservation for {holder} ({job}) has exceeded the "
                            f"{launch_timeout_minutes}-minute launch warning threshold and its child process cannot "
                            "be proven gone; seat remains held until host reboot or manual recovery after confirming "
                            f"the job is no longer running: `{recovery_cmd}`."
                        ),
                    )
                return SeatEval(
                    "held",
                    f"In use by {holder} ({job}) since {since} "
                    "(launcher exited during startup; child state unverified).",
                    warning=(
                        f"Launcher for {holder} ({job}) exited before recording the child PID; "
                        "seat remains held until host reboot or manual recovery after confirming the job "
                        f"is no longer running: `{recovery_cmd}`."
                    ),
                )

        if any(v == "live" for v, _ in verdicts):
            warning: str | None = None
            if now >= expires:
                age = _age_minutes(record, now)
                warning = (
                    f"{holder} ({job}) has held this seat for {age} minutes "
                    f"(over the {lock_ttl_minutes}-minute diagnostic threshold), "
                    "but its process is still alive; seat remains reserved."
                )
            return SeatEval("held", f"In use by {holder} ({job}) since {since}.", warning=warning)

        unknowns = [why for v, why in verdicts if v == "unknown"]
        if unknowns:
            if (
                record.get("launching") is True
                and record.get("child_pid") is None
                and _is_launch_timeout_exceeded(record, now, mono_now, launch_timeout_minutes)
            ):
                recovery_cmd = format_cli_command("release", holder, str(record["lease_id"]).strip(), folder=folder)
                return SeatEval(
                    "held",
                    f"In use by {holder} ({job}) since {since} "
                    f"(launcher identity unverified past {launch_timeout_minutes}-minute launch warning threshold).",
                    warning=(
                        f"Cannot verify liveness for launch reservation of {holder} ({job}) past the "
                        f"{launch_timeout_minutes}-minute launch warning threshold ({'; '.join(unknowns)}); "
                        "seat remains held until host reboot or manual recovery. "
                        f"Run `{recovery_cmd}` only after you have checked yourself that the wrapper and the job "
                        "are both stopped."
                    ),
                )
            age_note = f" and is past the {lock_ttl_minutes}-minute threshold" if now >= expires else ""
            warning = (
                f"Cannot verify liveness for {holder} ({job}){age_note} ({'; '.join(unknowns)}); "
                "seat remains reserved."
            )
            return SeatEval("held", f"In use by {holder} ({job}) since {since}.", warning=warning)

        reasons = "; ".join(why for _, why in verdicts)
        return SeatEval("stale", f"The job that held the seat has ended ({reasons}).")

    # Timer-only lease (no PID recorded)
    if now >= expires:
        return SeatEval("stale", f"The timer-only lease expired after {lock_ttl_minutes} minutes.")
    return SeatEval("held", f"In use by {holder} ({job}) since {since}.")


def _seat_key(record: dict | None) -> str:
    if not isinstance(record, dict) or record.get("corrupt"):
        return ""
    agent = record.get("agent")
    return agent.strip().casefold() if isinstance(agent, str) else ""


def _seat_views(
    folder: Path,
    when: datetime,
    identity_fn: IdentityFn,
    boot: HostBoot | None,
    lock_ttl_minutes: int,
    *,
    launch_timeout_minutes: int = DEFAULT_LAUNCH_TIMEOUT_MINUTES,
    mono_now: float | None = None,
) -> list[dict]:
    views = []
    for number, name in enumerate(SEAT_NAMES, start=1):
        path = folder / name
        record = read_json(path)
        ev = slot_state(
            record,
            when,
            identity_fn=identity_fn,
            boot=boot,
            lock_ttl_minutes=lock_ttl_minutes,
            launch_timeout_minutes=launch_timeout_minutes,
            mono_now=mono_now,
            folder=folder,
        )
        views.append(
            {
                "seat": number,
                "path": path,
                "record": record,
                "state": ev.state,
                "why": ev.why,
                "warning": ev.warning,
                "key": _seat_key(record) if ev.state != "corrupt" else "",
            }
        )
    return views


# --------------------------------------------------------------------------- fair queue


def _finite_float(value: object) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        num = float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError, OverflowError):
        return None
    return num if math.isfinite(num) else None


def _bounded_nonneg_float(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    num = _finite_float(value)
    if num is None or num < 0.0 or num > MAX_MONO_SECONDS:
        return None
    return num


def _validate_waiters_doc(doc: dict) -> tuple[dict[str, dict], int, str | None]:
    """Strictly validate a parsed ``heavy-slot.waiters.json`` object before any reboot discard or rewrite."""
    if not isinstance(doc, dict):
        return {}, 1, f"Waiters file {WAITERS_NAME} is schema-invalid (root must be an object)."
    if doc.get("corrupt"):
        return {}, 1, f"Waiters file {WAITERS_NAME} is unreadable or invalid ({doc.get('error')})."

    if "version" in doc:
        ver = doc.get("version")
        if type(ver) is not int or ver != 2:
            return {}, 1, f"Waiters file {WAITERS_NAME} is schema-invalid (invalid 'version')."
    if "boot_id" in doc and doc["boot_id"] is not None:
        if not isinstance(doc["boot_id"], str) or not doc["boot_id"].strip():
            return {}, 1, f"Waiters file {WAITERS_NAME} is schema-invalid (invalid 'boot_id')."
    if "boot_time" in doc and doc["boot_time"] is not None:
        if isinstance(doc["boot_time"], bool) or not isinstance(doc["boot_time"], (int, float)) or _finite_float(doc["boot_time"]) is None:
            return {}, 1, f"Waiters file {WAITERS_NAME} is schema-invalid (invalid 'boot_time')."
    if "uptime_seconds" in doc and doc["uptime_seconds"] is not None:
        if _bounded_nonneg_float(doc["uptime_seconds"]) is None:
            return {}, 1, f"Waiters file {WAITERS_NAME} is schema-invalid (invalid 'uptime_seconds')."

    rows = doc.get("waiters")
    if not isinstance(rows, dict):
        return {}, 1, f"Waiters file {WAITERS_NAME} is schema-invalid ('waiters' must be an object)."

    stored_next = doc.get("next_seq")
    if type(stored_next) is not int or stored_next <= 0 or stored_next > MAX_SEQ:
        return {}, 1, f"Waiters file {WAITERS_NAME} is schema-invalid ('next_seq' must be a bounded positive integer)."

    validated: dict[str, dict] = {}
    seen_seqs: set[int] = set()
    seen_agents: set[str] = set()
    max_seen_seq = 0

    for raw_key, row in rows.items():
        if not isinstance(row, dict):
            return {}, 1, f"Waiters file {WAITERS_NAME} has a malformed entry for '{raw_key}' (not an object)."
        agent = row.get("agent")
        if not isinstance(agent, str) or not agent.strip():
            return {}, 1, f"Waiters file {WAITERS_NAME} has a malformed entry for '{raw_key}' (invalid 'agent')."
        seen = _parse_iso(row.get("last_seen"))
        since = _parse_iso(row.get("since"))
        if seen is None or since is None:
            return {}, 1, f"Waiters file {WAITERS_NAME} has a malformed entry for '{agent.strip()}' (invalid timestamps)."
        seq_val = row.get("seq")
        if type(seq_val) is not int or seq_val <= 0 or seq_val > MAX_SEQ:
            return {}, 1, f"Waiters file {WAITERS_NAME} has a malformed entry for '{agent.strip()}' (invalid 'seq')."
        if seq_val in seen_seqs:
            return {}, 1, f"Waiters file {WAITERS_NAME} has duplicate sequence number {seq_val}."
        seen_seqs.add(seq_val)
        max_seen_seq = max(max_seen_seq, seq_val)

        key = agent.strip().casefold()
        if key in seen_agents:
            return {}, 1, f"Waiters file {WAITERS_NAME} has duplicate waiter entries for '{agent.strip()}'."
        seen_agents.add(key)

        raw_job = row.get("job")
        if raw_job is not None and not isinstance(raw_job, str):
            return {}, 1, f"Waiters file {WAITERS_NAME} has a malformed entry for '{agent.strip()}' (invalid 'job')."

        raw_mono = row.get("last_seen_mono")
        row_mono: float | None = None
        if raw_mono is not None:
            row_mono = _bounded_nonneg_float(raw_mono)
            if row_mono is None:
                return (
                    {},
                    1,
                    f"Waiters file {WAITERS_NAME} has a malformed entry for '{agent.strip()}' (invalid 'last_seen_mono').",
                )

        raw_waiter_id = row.get("waiter_id")
        if raw_waiter_id is not None and (not isinstance(raw_waiter_id, str) or not raw_waiter_id.strip()):
            return (
                {},
                1,
                f"Waiters file {WAITERS_NAME} has a malformed entry for '{agent.strip()}' (invalid 'waiter_id').",
            )

        raw_orig_seq = row.get("orig_seq")
        if raw_orig_seq is not None and (
            type(raw_orig_seq) is not int or raw_orig_seq <= 0 or raw_orig_seq > MAX_SEQ
        ):
            return (
                {},
                1,
                f"Waiters file {WAITERS_NAME} has a malformed entry for '{agent.strip()}' (invalid 'orig_seq').",
            )

        normalized: dict[str, object] = {
            "agent": agent.strip(),
            "job": (raw_job or "a job").strip() or "a job",
            "seq": seq_val,
            "since": row["since"],
            "last_seen": row["last_seen"],
        }
        if raw_waiter_id is not None:
            normalized["waiter_id"] = raw_waiter_id.strip()
        if raw_orig_seq is not None:
            normalized["orig_seq"] = raw_orig_seq
        if row_mono is not None:
            normalized["last_seen_mono"] = row_mono
        validated[key] = normalized

    if stored_next <= max_seen_seq:
        return {}, 1, f"Waiters file {WAITERS_NAME} is schema-invalid ('next_seq' must exceed all waiter seq values)."

    return validated, stored_next, None


def _load_waiters(
    folder: Path,
    when: datetime,
    mono_now: float | None,
    boot: HostBoot | None,
    waiter_ttl_minutes: int,
) -> tuple[dict[str, dict], int, str | None]:
    """Load and validate live waiters keyed by casefolded agent name plus next monotonic sequence.

    Always validates the queue document BEFORE any earlier-boot discard. Any unreadable or
    schema-invalid queue file returns an error string so admission fails closed (``77``) and
    preserves the file rather than silently dropping FIFO order.
    """
    doc = read_json(folder / WAITERS_NAME)
    if doc is None:
        return {}, 1, None

    validated, stored_next, err = _validate_waiters_doc(doc)
    if err is not None:
        return {}, 1, err

    # Only a schema-valid queue document from an earlier boot is discarded as empty.
    if is_earlier_boot(doc, boot)[0]:
        return {}, 1, None

    ttl_seconds = float(waiter_ttl_minutes) * 60.0
    ttl = timedelta(minutes=waiter_ttl_minutes)
    live: dict[str, dict] = {}
    for key, row in validated.items():
        row_mono = row.get("last_seen_mono")
        seen = _parse_iso(row.get("last_seen"))
        assert seen is not None  # guaranteed by _validate_waiters_doc
        # Expiration: prefer boot-scoped monotonic clock when available (immune to wall-clock jumps).
        if mono_now is not None and isinstance(row_mono, (int, float)):
            elapsed = mono_now - float(row_mono)
            if elapsed < -1.0 or elapsed > ttl_seconds:
                continue
        else:
            # Wall-clock fallback (e.g. unit tests injecting ``now`` without ``mono_fn``).
            if when - seen > ttl or seen - when > ttl:
                continue
        live[key] = row

    return live, stored_next, None


def _boot_fields(boot: HostBoot | None) -> dict:
    if boot is None:
        return {}
    out: dict = {}
    if boot.boot_id is not None:
        out["boot_id"] = boot.boot_id
    if boot.boot_time is not None:
        out["boot_time"] = boot.boot_time
    if boot.uptime_seconds is not None:
        out["uptime_seconds"] = boot.uptime_seconds
    return out


def _save_waiters(folder: Path, waiters: dict[str, dict], next_seq: int, boot: HostBoot | None) -> None:
    path = folder / WAITERS_NAME
    if not waiters:
        unlink_retry(path)
        return
    doc = {"version": 2, "next_seq": next_seq, "waiters": waiters, **_boot_fields(boot)}
    write_json_atomic(path, doc)


def _waiter_matches_consumed(row: dict, seat_record: dict) -> bool:
    """Return True only if ``row`` is the exact queue entry consumed when ``seat_record`` was acquired."""
    if not isinstance(row, dict) or not isinstance(seat_record, dict):
        return False
    consumed_id = seat_record.get("consumed_waiter_id")
    if isinstance(consumed_id, str) and consumed_id:
        row_id = row.get("waiter_id")
        return isinstance(row_id, str) and row_id.strip() == consumed_id
    consumed_seq = seat_record.get("consumed_waiter_seq")
    consumed_since = seat_record.get("consumed_waiter_since")
    if isinstance(consumed_seq, int) and not isinstance(consumed_seq, bool) and consumed_seq > 0:
        seq_match = row.get("seq") == consumed_seq or row.get("orig_seq") == consumed_seq
        return seq_match and row.get("since") == consumed_since
    return False


def _reconcile_waiter_for_agent(folder: Path, agent_key: str, seat_record: dict | None = None) -> str | None:
    """Validate waiters.json and remove only the leftover waiter entry tied to ``seat_record``.

    Returns an error string (leaving damaged bytes untouched) if ``waiters.json`` is malformed.
    """
    if seat_record is not None and (
        seat_record.get("consumed_waiter_id") is None and seat_record.get("consumed_waiter_seq") is None
    ):
        return None
    doc = read_json(folder / WAITERS_NAME)
    if doc is None:
        return None
    validated, _next_seq, err = _validate_waiters_doc(doc)
    if err is not None:
        return err
    remaining: dict[str, dict] = {}
    removed = False
    for key, row in validated.items():
        if key == agent_key and (seat_record is None or _waiter_matches_consumed(row, seat_record)):
            removed = True
            continue
        remaining[key] = row
    if not removed:
        return None
    try:
        if not remaining:
            unlink_retry(folder / WAITERS_NAME)
            return None
        updated = dict(doc)
        updated["waiters"] = remaining
        write_json_atomic(folder / WAITERS_NAME, updated)
    except OSError:
        pass
    return None


def _prune_leftover_stale_waiters(waiters: dict[str, dict], seats: list[dict]) -> None:
    """Drop only leftover waiter entries whose exact identity was consumed by a now-stale seat."""
    for seat in seats:
        if seat["state"] != "stale":
            continue
        key = seat["key"]
        if not key or key not in waiters:
            continue
        rec = seat.get("record")
        if isinstance(rec, dict) and _waiter_matches_consumed(waiters[key], rec):
            waiters.pop(key, None)


def _compact_waiter_seqs(waiters: dict[str, dict]) -> int:
    """Renumber live waiters ``1..N`` in strict FIFO order while preserving waiter identity.

    Preserves ``waiter_id`` untouched and records ``orig_seq`` on entries whose ``seq`` changes so
    legacy sequence-based reconciliation (seats without ``consumed_waiter_id``) still matches.
    Returns the next free sequence number ``N + 1``.
    """
    ordered = sorted(waiters.values(), key=lambda r: (int(r["seq"]), str(r.get("since") or "")))
    for new_seq, row in enumerate(ordered, start=1):
        old_seq = int(row["seq"])
        if old_seq != new_seq and "orig_seq" not in row:
            row["orig_seq"] = old_seq
        row["seq"] = new_seq
    return len(ordered) + 1


def _note_waiter(
    waiters: dict[str, dict],
    next_seq: int,
    agent: str,
    job: str,
    when: datetime,
    mono_now: float | None,
) -> int:
    key = agent.casefold()
    stamp = when.isoformat(timespec="microseconds")
    row = waiters.get(key)
    if row is None:
        if next_seq >= MAX_SEQ:
            next_seq = _compact_waiter_seqs(waiters)
        entry: dict = {
            "agent": agent,
            "job": job,
            "seq": next_seq,
            "waiter_id": uuid.uuid4().hex,
            "since": stamp,
            "last_seen": stamp,
        }
        if mono_now is not None:
            entry["last_seen_mono"] = round(mono_now, 3)
        waiters[key] = entry
        return next_seq + 1
    row["job"] = job
    row["last_seen"] = stamp
    if mono_now is not None:
        row["last_seen_mono"] = round(mono_now, 3)
    return next_seq


def _first_waiter(waiters: dict[str, dict], skip: frozenset[str] = frozenset()) -> dict | None:
    """Return the lowest-``seq`` eligible waiter in linear time."""
    return min(
        (r for k, r in waiters.items() if k not in skip),
        key=lambda r: (int(r["seq"]), str(r.get("since") or "")),
        default=None,
    )


def _sorted_waiters(waiters: dict[str, dict]) -> list[dict]:
    return sorted(waiters.values(), key=lambda r: (int(r["seq"]), str(r.get("since") or "")))


# --------------------------------------------------------------------------- acquire / attach / release


def _safe_boot(boot_fn: Callable[[], HostBoot]) -> tuple[HostBoot | None, str | None]:
    try:
        return boot_fn(), None
    except UnsupportedPlatformError as exc:
        return None, str(exc)


def acquire(
    agent: str,
    job: str,
    *,
    directory: str | Path | None = None,
    pid: int | None = None,
    pid_started: float | None = None,
    pid_start_ticks: int | None = None,
    launching: bool = False,
    now: datetime | None = None,
    mono_fn: Callable[[], float] | None = None,
    mem_fn: MemoryReader | None = None,
    identity_fn: IdentityFn = process_identity,
    boot_fn: Callable[[], HostBoot] = host_boot_identity,
    mutex_fn: Callable = file_mutex,
    config: SlotConfig | None = None,
) -> AcquireResult:
    """Attempt to acquire a heavy-job seat. Returns ``AcquireResult(code, message, lease_id, seat)``."""
    clean_agent = str(agent).strip() if agent is not None else ""
    clean_job = str(job).strip() if job is not None else ""
    if not clean_agent:
        return AcquireResult(EXIT_USAGE, "Agent name must not be empty.")
    if not clean_job:
        return AcquireResult(EXIT_USAGE, "Job name must not be empty.")
    if pid is not None and (isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0):
        return AcquireResult(EXIT_USAGE, "PID must be a positive integer.")

    folder = resolve_dir(directory)
    me = clean_agent.casefold()

    try:
        ensure_supported_platform()
    except UnsupportedPlatformError as exc:
        return AcquireResult(EXIT_USAGE, str(exc))

    resolved_started = pid_started
    resolved_ticks = pid_start_ticks
    if pid is not None and resolved_started is None and resolved_ticks is None:
        try:
            pinfo = identity_fn(pid)
        except UnsupportedPlatformError as exc:
            return AcquireResult(EXIT_USAGE, str(exc))
        if pinfo.state == "gone":
            return AcquireResult(EXIT_USAGE, f"Process {pid} is not running ({pinfo.detail}).")
        resolved_started = pinfo.started
        resolved_ticks = pinfo.start_ticks

    committed = False
    warnings_list: list[str] = []
    try:
        with mutex_fn(folder / MUTEX_NAME, timeout=MUTEX_TIMEOUT_SECONDS):
            # Sample wall time, monotonic clock, and boot/uptime INSIDE the mutex so a stale
            # pre-lock sample can never evict a live seat or drop a newly enqueued waiter.
            boot, boot_err = _safe_boot(boot_fn)
            if boot_err is not None:
                return AcquireResult(EXIT_USAGE, boot_err)
            when = _now(now)
            mono_now = _mono(now, mono_fn)

            cfg, cfg_err = load_config(folder, config)
            if cfg_err is not None:
                return AcquireResult(EXIT_CANNOT_CHECK, cfg_err)

            drain_info = read_drain(folder)
            max_val, max_why = read_max(folder, default_max=cfg.max_seats)
            max_holders = min(max_val, MAX_SEATS)
            draining = drain_info["active"] or max_holders == 0

            seats = _seat_views(
                folder,
                when,
                identity_fn,
                boot,
                cfg.lock_ttl_minutes,
                launch_timeout_minutes=cfg.launch_timeout_minutes,
                mono_now=mono_now,
            )
            waiters, next_seq, waiters_err = _load_waiters(folder, when, mono_now, boot, cfg.waiter_ttl_minutes)

            if draining:
                reason = drain_info["reason"] or max_why
                # Refresh existing waiter so it does not silently expire during a short drain.
                if waiters_err is None and me in waiters:
                    next_seq = _note_waiter(waiters, next_seq, clean_agent, clean_job, when, mono_now)
                    _save_waiters(folder, waiters, next_seq, boot)
                detail = f" ({reason})" if reason else ""
                return AcquireResult(
                    EXIT_WAIT_BUSY,
                    f"The heavy-job slot is draining{detail}. No new heavy jobs may start right now.",
                )

            corrupt_seats = [s for s in seats if s["state"] == "corrupt"]
            if corrupt_seats:
                affected = ", ".join(f"seat {s['seat']} ({s['path'].name})" for s in corrupt_seats)
                return AcquireResult(
                    EXIT_CANNOT_CHECK,
                    f"Cannot safely admit a job because {affected} is unreadable or invalid: "
                    f"{corrupt_seats[0]['why']}",
                )

            if waiters_err is not None:
                repair_cmd = format_cli_command("repair-queue", folder=folder)
                return AcquireResult(
                    EXIT_CANNOT_CHECK,
                    f"Cannot safely admit a job because the waiter queue at {folder / WAITERS_NAME} is unreadable or invalid: "
                    f"{waiters_err} Run `{repair_cmd}` to back up the damaged file and reset to an empty queue "
                    "(this clears prior FIFO wait order).",
                )

            _prune_leftover_stale_waiters(waiters, seats)

            live = [s for s in seats if s["state"] == "held"]
            mine = next((s for s in live if s["key"] == me), None)
            if mine is not None:
                warn_suffix = f" Warning: {mine['warning']}" if mine.get("warning") else ""
                return AcquireResult(
                    EXIT_WAIT_BUSY,
                    f"You already hold seat {mine['seat']} for {mine['record']['job']} "
                    f"(one seat per agent). Release it before starting another heavy job.{warn_suffix}",
                )

            # Read memory INSIDE the mutex right before the admission decision, compared in exact bytes.
            try:
                reading, mem_err = read_memory_diagnostic(mem_fn)
            except UnsupportedPlatformError as exc:
                return AcquireResult(EXIT_USAGE, str(exc))

            if reading is None:
                next_seq = _note_waiter(waiters, next_seq, clean_agent, clean_job, when, mono_now)
                _save_waiters(folder, waiters, next_seq, boot)
                return AcquireResult(EXIT_CANNOT_CHECK, mem_err or MSG_NO_MEMORY_READING)

            free_gib = _fmt_gib(reading.avail_bytes)
            total_gib = _fmt_gib(reading.total_bytes)

            if reading.avail_bytes < cfg.first_seat_min_free_bytes:
                next_seq = _note_waiter(waiters, next_seq, clean_agent, clean_job, when, mono_now)
                _save_waiters(folder, waiters, next_seq, boot)
                floor_gib = _fmt_gib(cfg.first_seat_min_free_bytes)
                shown = _fmt_below_gib(reading.avail_bytes, cfg.first_seat_min_free_bytes)
                return AcquireResult(
                    EXIT_WAIT_MEMORY,
                    f"Only {shown} of {total_gib:.0f} GiB memory is free. "
                    f"A heavy job needs {floor_gib:.0f} GiB. Wait and try again.",
                )

            if len(live) >= max_holders:
                next_seq = _note_waiter(waiters, next_seq, clean_agent, clean_job, when, mono_now)
                _save_waiters(folder, waiters, next_seq, boot)
                seat_warnings = [str(s["warning"]) for s in live if s.get("warning")]
                warn_suffix = f" Warning: {' '.join(seat_warnings)}" if seat_warnings else ""
                if len(live) == 1:
                    return AcquireResult(EXIT_WAIT_BUSY, f"{_busy_text(live[0]['record'])}{warn_suffix}")
                one, two = live[0]["record"], live[1]["record"]
                return AcquireResult(
                    EXIT_WAIT_BUSY,
                    f"Both heavy-job seats are in use: {_who(one)} since {_clock(one.get('acquired_at'))} and "
                    f"{_who(two)} since {_clock(two.get('acquired_at'))}. {ASK_AGAIN}{warn_suffix}",
                )

            first = _first_waiter(waiters, skip=frozenset(s["key"] for s in live if s["key"]))
            if first is not None and str(first["agent"]).casefold() != me:
                next_seq = _note_waiter(waiters, next_seq, clean_agent, clean_job, when, mono_now)
                _save_waiters(folder, waiters, next_seq, boot)
                turn = (
                    f"it is {first['agent']}'s turn ({first.get('job') or 'a job'}, waiting "
                    f"since {_clock(first.get('since'))}). {ASK_AGAIN}"
                )
                if not live:
                    return AcquireResult(EXIT_WAIT_BUSY, f"The slot is free, but {turn}")
                return AcquireResult(EXIT_WAIT_BUSY, f"The second heavy-job seat is free, but {turn}")

            if live and reading.avail_bytes < cfg.second_seat_min_free_bytes:
                next_seq = _note_waiter(waiters, next_seq, clean_agent, clean_job, when, mono_now)
                _save_waiters(folder, waiters, next_seq, boot)
                second_gib = _fmt_gib(cfg.second_seat_min_free_bytes)
                shown = _fmt_below_gib(reading.avail_bytes, cfg.second_seat_min_free_bytes)
                return AcquireResult(
                    EXIT_WAIT_BUSY,
                    _busy_text(
                        live[0]["record"],
                        f"A second heavy job may start only when {second_gib:.0f} GiB of memory is free; "
                        f"now {shown} of {total_gib:.0f} GiB is free. ",
                    ),
                )

            target = next(s for s in seats if s["state"] != "held")
            lease_id = uuid.uuid4().hex
            consumed_row = waiters.get(me)
            doc: dict[str, object] = {
                "version": 2,
                "lease_id": lease_id,
                "agent": clean_agent,
                "job": clean_job,
                "pid": pid,
                "pid_started": resolved_started,
                "pid_start_ticks": resolved_ticks,
                "child_pid": None,
                "child_pid_started": None,
                "child_pid_start_ticks": None,
                "launching": bool(launching),
                **_boot_fields(boot),
                "acquired_at": when.isoformat(timespec="microseconds"),
                "expires_at": (when + timedelta(minutes=cfg.lock_ttl_minutes)).isoformat(timespec="microseconds"),
            }
            if consumed_row is not None:
                if consumed_row.get("waiter_id"):
                    doc["consumed_waiter_id"] = consumed_row["waiter_id"]
                doc["consumed_waiter_seq"] = consumed_row["seq"]
                doc["consumed_waiter_since"] = consumed_row["since"]
            if mono_now is not None:
                doc["acquired_mono"] = round(mono_now, 3)
            # Write the seat durably BEFORE popping the waiter so a write failure never loses queue position.
            write_json_atomic(target["path"], doc)
            committed = True
            # The seat is now committed: queue cleanup or mutex unlock/close failure must NEVER hide the lease ID.
            if target["state"] == "stale" and target.get("warning"):
                warnings_list.append(f"Warning: {target['warning']}")
            if launching and (boot is None or not boot.boot_id):
                warnings_list.append(
                    "Warning: reliable host boot_id evidence was unavailable while creating this launch "
                    "reservation; if the launcher exits before recording the child PID, the seat will remain held "
                    "until host reboot or manual lease-based release."
                )
            if me in waiters:
                waiters.pop(me, None)
                try:
                    _save_waiters(folder, waiters, next_seq, boot)
                except OSError as exc:
                    warnings_list.append(
                        f"Warning: seat {target['seat']} is held, but waiter queue cleanup failed ({exc})."
                    )
    except TimeoutError as exc:
        if not committed:
            return AcquireResult(EXIT_WAIT_BUSY, MSG_BUSY)
        warnings_list.append(
            f"Warning: seat {target['seat']} is held, but releasing the state mutex timed out ({exc})."
        )
    except OSError as exc:
        if not committed:
            return AcquireResult(EXIT_CANNOT_CHECK, f"Could not update slot state: {exc}")
        warnings_list.append(
            f"Warning: seat {target['seat']} is held, but releasing the state mutex failed ({exc})."
        )

    cleanup_warning: str | None = " ".join(warnings_list) if warnings_list else None

    took_over = " (the old holder had finished)" if target["state"] == "stale" else ""
    beside = f", next to {_who(live[0]['record'])}" if live else ""
    message = (
        f"You have seat {target['seat']} of the heavy-job slot for {clean_job}{took_over}{beside}. "
        f"Lease ID: {lease_id}. Free memory: {free_gib:.1f} GiB. "
        f"Release it with your lease ID when the job ends."
    )
    if cleanup_warning:
        message = f"{message} {cleanup_warning}"
    return AcquireResult(
        EXIT_OK,
        message,
        lease_id=lease_id,
        seat=target["seat"],
        warning=cleanup_warning,
    )


def attach_child(
    lease_id: str,
    child_pid: int,
    child_info: ProcInfo,
    *,
    directory: str | Path | None = None,
    mutex_fn: Callable = file_mutex,
) -> bool:
    """Record the spawned child process identity on an active lease and clear ``launching``."""
    folder = resolve_dir(directory)
    try:
        with mutex_fn(folder / MUTEX_NAME, timeout=MUTEX_TIMEOUT_SECONDS):
            for name in SEAT_NAMES:
                path = folder / name
                record = read_json(path)
                if isinstance(record, dict) and not record.get("corrupt") and record.get("lease_id") == lease_id:
                    record["child_pid"] = int(child_pid)
                    record["child_pid_started"] = child_info.started
                    record["child_pid_start_ticks"] = child_info.start_ticks
                    record["launching"] = False
                    write_json_atomic(path, record)
                    return True
    except (TimeoutError, OSError):
        return False
    return False


def release(
    agent: str,
    lease_id: str,
    *,
    directory: str | Path | None = None,
    mutex_fn: Callable = file_mutex,
) -> ActionResult:
    """Release a seat by matching both ``agent`` (case-insensitive) and ``lease_id``.

    A delayed, repeated, or wrong lease ID never touches a newer lease or a damaged seat.
    """
    clean_agent = str(agent).strip() if agent is not None else ""
    clean_lease = str(lease_id).strip() if lease_id is not None else ""
    if not clean_agent:
        return ActionResult(EXIT_USAGE, "Agent name must not be empty.")
    if not clean_lease:
        return ActionResult(EXIT_USAGE, "Lease ID is required to release a seat.")
    try:
        ensure_supported_platform()
    except UnsupportedPlatformError as exc:
        return ActionResult(EXIT_USAGE, str(exc))

    folder = resolve_dir(directory)
    me = clean_agent.casefold()
    try:
        with mutex_fn(folder / MUTEX_NAME, timeout=MUTEX_TIMEOUT_SECONDS):
            records = [(idx, folder / name, read_json(folder / name)) for idx, name in enumerate(SEAT_NAMES, start=1)]
            present = [(idx, path, rec) for idx, path, rec in records if rec is not None]
            if not present:
                return ActionResult(EXIT_OK, "The heavy-job slot was already free.")

            matched = None
            same_agent_wrong_lease = False
            has_corrupt = False
            for idx, path, rec in present:
                ok, _err = validate_seat_record(rec)
                if not ok:
                    has_corrupt = True
                    continue
                rec_agent = rec["agent"].strip().casefold()
                rec_lease = rec["lease_id"].strip()
                if rec_agent == me and rec_lease == clean_lease:
                    matched = (idx, path, rec)
                    break
                if rec_agent == me:
                    same_agent_wrong_lease = True

            if matched is not None:
                _idx, path, rec = matched
                unlink_retry(path)
                reconcile_err = _reconcile_waiter_for_agent(folder, me, rec)
                if reconcile_err is not None:
                    repair_cmd = format_cli_command("repair-queue", folder=folder)
                    return ActionResult(
                        EXIT_CANNOT_CHECK,
                        f"Your heavy-job seat was released, but waiter queue reconciliation could not proceed: "
                        f"{reconcile_err} The damaged queue file was preserved at {folder / WAITERS_NAME}. "
                        f"Run `{repair_cmd}` to back it up and reset to an empty queue (clears prior FIFO order).",
                    )
                others = [(i, p, r) for i, p, r in present if p != path]
                if not others:
                    return ActionResult(EXIT_OK, "The heavy-job slot is free again.")
                o_idx, _o_path, o_rec = others[0]
                o_ok, _ = validate_seat_record(o_rec)
                if not o_ok:
                    return ActionResult(
                        EXIT_OK,
                        f"Your heavy-job seat is free again. Seat {o_idx} is unreadable and needs inspection.",
                    )
                return ActionResult(
                    EXIT_OK,
                    f"Your heavy-job seat is free again. {_who(o_rec)} still has the other seat.",
                )

            if same_agent_wrong_lease:
                return ActionResult(
                    EXIT_NOT_HOLDER,
                    f"Lease ID '{clean_lease}' does not match the active lease for {clean_agent}. Nothing changed.",
                )
            if has_corrupt:
                return ActionResult(
                    EXIT_NOT_HOLDER,
                    "No seat matched your lease ID, and a damaged seat file cannot be erased without matching lease "
                    "ownership. Nothing changed.",
                )
            names = " and ".join(str(rec.get("agent") or "an unknown agent") for _i, _p, rec in present)
            return ActionResult(
                EXIT_NOT_HOLDER,
                f"The slot is held by {names}, not by your lease. Nothing changed.",
            )
    except TimeoutError:
        return ActionResult(EXIT_WAIT_BUSY, MSG_BUSY)
    except OSError as exc:
        return ActionResult(EXIT_CANNOT_CHECK, f"Could not update slot state: {exc}")


# --------------------------------------------------------------------------- safe drain & resume


def drain(
    reason: str = "",
    *,
    directory: str | Path | None = None,
    now: datetime | None = None,
    mono_fn: Callable[[], float] | None = None,
    identity_fn: IdentityFn = process_identity,
    boot_fn: Callable[[], HostBoot] = host_boot_identity,
    mutex_fn: Callable = file_mutex,
    config: SlotConfig | None = None,
) -> ActionResult:
    """Stop new admissions atomically under the mutex; running jobs continue and finish normally."""
    folder = resolve_dir(directory)
    try:
        ensure_supported_platform()
    except UnsupportedPlatformError as exc:
        return ActionResult(EXIT_USAGE, str(exc))
    clean_reason = str(reason or "").strip()
    try:
        with mutex_fn(folder / MUTEX_NAME, timeout=MUTEX_TIMEOUT_SECONDS):
            boot, boot_err = _safe_boot(boot_fn)
            if boot_err is not None:
                return ActionResult(EXIT_USAGE, boot_err)
            when = _now(now)
            mono_now = _mono(now, mono_fn)
            cfg, _cfg_err = load_config(folder, config)
            doc = {
                "version": 2,
                "draining": True,
                "reason": clean_reason,
                "since": when.isoformat(timespec="seconds"),
            }
            write_json_atomic(folder / DRAIN_NAME, doc)
            views = _seat_views(
                folder,
                when,
                identity_fn,
                boot,
                cfg.lock_ttl_minutes,
                launch_timeout_minutes=cfg.launch_timeout_minutes,
                mono_now=mono_now,
            )
            in_use = sum(1 for v in views if v["state"] == "held")
            corrupt = sum(1 for v in views if v["state"] == "corrupt")
    except TimeoutError:
        return ActionResult(EXIT_WAIT_BUSY, MSG_BUSY)
    except OSError as exc:
        return ActionResult(EXIT_CANNOT_CHECK, f"Could not enable drain mode: {exc}")

    reason_text = f" ({clean_reason})" if clean_reason else ""
    if in_use == 0 and corrupt == 0:
        return ActionResult(
            EXIT_OK,
            f"Draining enabled{reason_text}. No heavy jobs are running (drained).",
        )
    parts = []
    if in_use:
        parts.append(f"{in_use} seat(s) still in use")
    if corrupt:
        parts.append(f"{corrupt} seat(s) unreadable")
    return ActionResult(
        EXIT_OK,
        f"Draining enabled{reason_text}. No new heavy jobs will start; {', '.join(parts)} — "
        "running jobs will finish normally.",
    )


def resume(
    *,
    directory: str | Path | None = None,
    mutex_fn: Callable = file_mutex,
    config: SlotConfig | None = None,
) -> ActionResult:
    """Clear drain mode atomically under the mutex."""
    try:
        ensure_supported_platform()
    except UnsupportedPlatformError as exc:
        return ActionResult(EXIT_USAGE, str(exc))
    folder = resolve_dir(directory)
    try:
        with mutex_fn(folder / MUTEX_NAME, timeout=MUTEX_TIMEOUT_SECONDS):
            cfg, cfg_err = load_config(folder, config)
            unlink_retry(folder / DRAIN_NAME)
            max_val, max_why = read_max(folder, default_max=cfg.max_seats)
    except TimeoutError:
        return ActionResult(EXIT_WAIT_BUSY, MSG_BUSY)
    except OSError as exc:
        return ActionResult(EXIT_CANNOT_CHECK, f"Could not clear drain mode: {exc}")

    if cfg_err is not None:
        return ActionResult(
            EXIT_OK,
            f"Drain marker removed, but configuration is invalid so new admissions remain blocked ({cfg_err}).",
        )
    if max_val == 0:
        return ActionResult(
            EXIT_OK,
            f"Drain marker removed, but the effective cap is still 0 ({max_why}) so new admissions remain paused.",
        )
    return ActionResult(EXIT_OK, "Draining cleared. Heavy-job admissions resumed.")


def _write_bytes_durable(path: Path, data: bytes) -> None:
    """Durably write raw bytes to ``path`` via temp file + fsync + atomic replace + parent dir fsync."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp")
    try:
        with open(tmp, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
        _fsync_parent_dir(path.parent)
    except BaseException:
        try:
            unlink_retry(tmp, attempts=3, delay=0.01)
        except OSError:
            pass
        raise


def repair_queue(
    *,
    directory: str | Path | None = None,
    now: datetime | None = None,
    mutex_fn: Callable = file_mutex,
) -> ActionResult:
    """Back up a damaged ``heavy-slot.waiters.json`` next to it with a timestamp and reset to an empty queue.

    Reads the queue file bytes ONCE under the mutex and validates those exact bytes before taking
    any action. An I/O error returns exit 77 and changes nothing; a valid queue is left untouched.
    """
    try:
        ensure_supported_platform()
    except UnsupportedPlatformError as exc:
        return ActionResult(EXIT_USAGE, str(exc))
    folder = resolve_dir(directory)
    waiters_path = folder / WAITERS_NAME
    try:
        with mutex_fn(folder / MUTEX_NAME, timeout=MUTEX_TIMEOUT_SECONDS):
            when = _now(now)
            try:
                raw_bytes = read_bytes_retry(waiters_path)
            except FileNotFoundError:
                return ActionResult(EXIT_OK, f"No waiter queue file found at {waiters_path}; queue is already empty.")
            doc = parse_json_bytes(raw_bytes)
            _validated, _next_seq, err = _validate_waiters_doc(doc)
            if err is None:
                return ActionResult(EXIT_OK, f"Waiter queue at {waiters_path} is already valid; no changes made.")
            stamp = when.strftime("%Y%m%dT%H%M%SZ")
            backup_path = folder / f"{WAITERS_NAME}.corrupt-{stamp}.bak"
            if backup_path.exists():
                backup_path = folder / f"{WAITERS_NAME}.corrupt-{stamp}-{uuid.uuid4().hex[:6]}.bak"
            _write_bytes_durable(backup_path, raw_bytes)
            unlink_retry(waiters_path)
            _fsync_parent_dir(folder)
    except TimeoutError:
        return ActionResult(EXIT_WAIT_BUSY, MSG_BUSY)
    except OSError as exc:
        return ActionResult(EXIT_CANNOT_CHECK, f"Could not repair waiter queue at {waiters_path}: {exc}")

    return ActionResult(
        EXIT_OK,
        f"Backed up damaged waiter queue to {backup_path} and reset to an empty queue "
        "(prior FIFO wait order was cleared).",
    )


# --------------------------------------------------------------------------- consistent status snapshot


def status(
    *,
    directory: str | Path | None = None,
    now: datetime | None = None,
    mono_fn: Callable[[], float] | None = None,
    mem_fn: MemoryReader | None = None,
    identity_fn: IdentityFn = process_identity,
    boot_fn: Callable[[], HostBoot] = host_boot_identity,
    mutex_fn: Callable | None = None,
    config: SlotConfig | None = None,
) -> dict:
    """Return a consistent snapshot of seats, waiters, drain state, and memory."""
    folder = resolve_dir(directory)
    lock_fn = mutex_fn or file_mutex
    ensure_supported_platform()

    def _collect() -> tuple[datetime, SlotConfig, str | None, list[dict], list[dict], str | None, int, str, dict]:
        boot, boot_err = _safe_boot(boot_fn)
        if boot_err is not None:
            raise UnsupportedPlatformError(boot_err)
        when = _now(now)
        mono_now = _mono(now, mono_fn)
        cfg, cfg_err = load_config(folder, config)
        views = _seat_views(
            folder,
            when,
            identity_fn,
            boot,
            cfg.lock_ttl_minutes,
            launch_timeout_minutes=cfg.launch_timeout_minutes,
            mono_now=mono_now,
        )
        waiters, _next_seq, waiters_warn = _load_waiters(folder, when, mono_now, boot, cfg.waiter_ttl_minutes)
        max_val, max_why = read_max(folder, default_max=cfg.max_seats)
        drain_info = read_drain(folder)
        return when, cfg, cfg_err, views, _sorted_waiters(waiters), waiters_warn, max_val, max_why, drain_info

    # Read under the mutex for a single consistent snapshot across seats, waiters, max, and drain.
    # Never fall back to an unlocked read that could report a false "drained" or "free" result.
    try:
        with lock_fn(folder / MUTEX_NAME, timeout=min(2.0, MUTEX_TIMEOUT_SECONDS)):
            when, cfg, cfg_err, views, waiting, waiters_warn, max_val, max_why, drain_info = _collect()
    except (TimeoutError, OSError) as exc:
        reading, mem_err = read_memory_diagnostic(mem_fn)
        free_gb = round(reading.avail_bytes / GIB, 2) if reading else None
        total_gb = round(reading.total_bytes / GIB, 2) if reading else None
        commit_free_gb = (
            round(reading.commit_avail_bytes / GIB, 2)
            if reading and reading.commit_avail_bytes is not None
            else None
        )
        commit_total_gb = (
            round(reading.commit_total_bytes / GIB, 2)
            if reading and reading.commit_total_bytes is not None
            else None
        )
        exit_code = EXIT_WAIT_BUSY if isinstance(exc, TimeoutError) else EXIT_CANNOT_CHECK
        warn = f"Could not lock slot state ({exc}); seat and drain status are unknown."
        unknown_warnings = [warn]
        if mem_err:
            unknown_warnings.append(mem_err)
        return {
            "state": "unknown",
            "why": warn,
            "snapshot_consistent": False,
            "exit_code": exit_code,
            "waiters": [],
            "holder": None,
            "age_minutes": None,
            "free_gb": free_gb,
            "total_gb": total_gb,
            "free_bytes": reading.avail_bytes if reading else None,
            "total_bytes": reading.total_bytes if reading else None,
            "commit_free_gb": commit_free_gb,
            "commit_total_gb": commit_total_gb,
            "commit_free_bytes": reading.commit_avail_bytes if reading else None,
            "commit_total_bytes": reading.commit_total_bytes if reading else None,
            "cgroup_free_bytes": reading.cgroup_avail_bytes if reading else None,
            "cgroup_limit_bytes": reading.cgroup_limit_bytes if reading else None,
            "seats": [],
            "seats_in_use": None,
            "max_holders": None,
            "max_why": "unknown (slot mutex unavailable)",
            "max_file": str(folder / MAX_NAME),
            "first_seat_min_free_gb": None,
            "second_seat_min_free_gb": None,
            "draining": None,
            "drain_reason": "",
            "drain_since": None,
            "drained": None,
            "drain_state": "unknown",
            "waiters_corrupt": None,
            "config_error": None,
            "memory_error": mem_err or (MSG_NO_MEMORY_READING if reading is None else None),
            "admissions_blocked": None,
            "warnings": unknown_warnings,
        }

    reading, mem_err = read_memory_diagnostic(mem_fn)
    primary = (
        next((v for v in views if v["state"] == "corrupt"), None)
        or next((v for v in views if v["state"] == "held"), None)
        or next((v for v in views if v["state"] == "stale"), None)
        or views[0]
    )
    record = primary["record"]
    max_holders = min(max_val, MAX_SEATS)
    seats_in_use = sum(1 for v in views if v["state"] == "held")
    has_corrupt = any(v["state"] == "corrupt" for v in views)
    draining = drain_info["active"] or max_holders == 0
    drain_reason = drain_info["reason"] or (max_why if max_holders == 0 else "")
    drained = draining and seats_in_use == 0 and not has_corrupt and not drain_info["corrupt"]
    drain_state = "drained" if drained else ("draining" if draining else "open")

    warnings: list[str] = []
    if cfg_err:
        warnings.append(cfg_err)
    if drain_info["corrupt"]:
        warnings.append(f"Drain file {DRAIN_NAME}: {drain_info['reason']}")
    if waiters_warn:
        repair_cmd = format_cli_command("repair-queue", folder=folder)
        warnings.append(
            f"{waiters_warn} Admissions are blocked; run `{repair_cmd}` to back up {folder / WAITERS_NAME} "
            "and reset to an empty queue (clears prior FIFO order)."
        )
    memory_error = mem_err or (MSG_NO_MEMORY_READING if reading is None else None)
    if memory_error:
        warnings.append(memory_error)
    for v in views:
        if v["warning"]:
            warnings.append(f"Seat {v['seat']}: {v['warning']}")
        if v["state"] == "corrupt":
            warnings.append(f"Seat {v['seat']}: {v['why']}")

    free_gb = round(reading.avail_bytes / GIB, 2) if reading else None
    total_gb = round(reading.total_bytes / GIB, 2) if reading else None
    commit_free_gb = (
        round(reading.commit_avail_bytes / GIB, 2)
        if reading and reading.commit_avail_bytes is not None
        else None
    )
    commit_total_gb = (
        round(reading.commit_total_bytes / GIB, 2)
        if reading and reading.commit_total_bytes is not None
        else None
    )

    return {
        "state": primary["state"],
        "why": primary["why"],
        "snapshot_consistent": True,
        "exit_code": EXIT_OK,
        "waiters": waiting,
        "holder": record if isinstance(record, dict) else None,
        "age_minutes": _age_minutes(record, when),
        "free_gb": free_gb,
        "total_gb": total_gb,
        "free_bytes": reading.avail_bytes if reading else None,
        "total_bytes": reading.total_bytes if reading else None,
        "commit_free_gb": commit_free_gb,
        "commit_total_gb": commit_total_gb,
        "commit_free_bytes": reading.commit_avail_bytes if reading else None,
        "commit_total_bytes": reading.commit_total_bytes if reading else None,
        "cgroup_free_bytes": reading.cgroup_avail_bytes if reading else None,
        "cgroup_limit_bytes": reading.cgroup_limit_bytes if reading else None,
        "seats": [
            {
                "seat": v["seat"],
                "state": v["state"],
                "why": v["why"],
                "warning": v["warning"],
                "holder": v["record"] if isinstance(v["record"], dict) else None,
                "age_minutes": _age_minutes(v["record"], when),
            }
            for v in views
        ],
        "seats_in_use": seats_in_use,
        "max_holders": max_holders,
        "max_why": max_why,
        "max_file": str(folder / MAX_NAME),
        "first_seat_min_free_gb": round(cfg.first_seat_min_free_bytes / GIB, 2),
        "second_seat_min_free_gb": round(cfg.second_seat_min_free_bytes / GIB, 2),
        "draining": draining,
        "drain_reason": drain_reason,
        "drain_since": drain_info["since"],
        "drained": drained,
        "drain_state": drain_state,
        "waiters_corrupt": bool(waiters_warn),
        "config_error": bool(cfg_err),
        "memory_error": memory_error,
        "admissions_blocked": bool(cfg_err or has_corrupt or waiters_warn or draining or reading is None),
        "warnings": warnings,
    }
