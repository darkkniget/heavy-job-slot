"""Command-line interface and foreground job runner for heavy-job-slot."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from datetime import datetime
from pathlib import Path

from heavy_job_slot._platform import (
    HostBoot, IdentityFn, MemoryReader, UnsupportedPlatformError,
    ensure_supported_platform, host_boot_identity, process_identity,
)
from heavy_job_slot._state import ENV_DIR, file_mutex, format_cli_command, resolve_dir
from heavy_job_slot.core import (
    EXIT_OK, EXIT_USAGE, EXIT_WAIT_BUSY, MAX_NAME, ActionResult, BootFn, MonoFn, SlotConfig,
    _clock, _who, acquire, attach_child, drain, release, repair_queue, resume, status,
)

EPILOG = (
    "exit codes:\n"
    "  0   done (seat acquired, released, status shown, drain/resume updated, or child exited 0)\n"
    "  1   not your seat: wrong agent or lease ID; nothing changed\n"
    "  2   bad command, invalid arguments, unsupported platform, or job command could not be "
    "started\n"
    "  75  wait: no free seat, not enough memory for a second job, another agent's turn, "
    "draining, or busy\n"
    "  76  wait: not enough free memory (default floor: 8 GiB)\n"
    "  77  cannot check memory or corrupt/invalid state file: do not start the job\n\n"
    "Up to 2 heavy jobs from 2 different agents may run at once. The second job needs 20 GiB "
    "free by default.\n"
    f"To cap concurrency to 1 (or 0 to drain), write 0, 1, or 2 into {MAX_NAME} in the state "
    "folder,\n"
    "or use `heavy-slot drain` / `heavy-slot resume`. Process-backed leases stay held while "
    "the job is alive."
)


def _err(text: str) -> None:
    print(text, file=sys.stderr)


# --------------------------------------------------------------------------- foreground runner

ATTACH_CHILD_RETRIES = 4
ATTACH_CHILD_RETRY_DELAY = 0.1


def _is_windows() -> bool:
    return os.name == "nt"


def _in_terminal_foreground_group() -> bool:
    """Return True if this POSIX process is in its controlling terminal's foreground group."""
    if _is_windows() or not (hasattr(os, "tcgetpgrp") and hasattr(os, "getpgrp")):
        return False
    try:
        fd = os.open("/dev/tty", os.O_RDONLY | getattr(os, "O_NOCTTY", 0))
    except OSError:
        return False
    try:
        fg_pgrp = os.tcgetpgrp(fd)
        return fg_pgrp > 0 and os.getpgrp() == fg_pgrp
    except OSError:
        return False
    finally:
        os.close(fd)


def run(
    agent: str, job: str, child_argv: list[str], *,
    directory: str | Path | None = None, now: datetime | None = None,
    mono_fn: MonoFn | None = None, mem_fn: MemoryReader | None = None,
    identity_fn: IdentityFn = process_identity, boot_fn: BootFn = host_boot_identity,
    mutex_fn: Callable = file_mutex, config: SlotConfig | None = None,
    popen_fn: Callable[..., subprocess.Popen] = subprocess.Popen, isolate_session: bool = False,
) -> int:
    """Acquire a seat, run ``child_argv`` via ``Popen``, wait for it, then release by lease ID."""
    clean_agent = str(agent).strip() if agent is not None else ""
    clean_job = str(job).strip() if job is not None else ""
    for ok, err_msg in (
        (bool(clean_agent), "Agent name must not be empty."),
        (bool(clean_job), "Job name must not be empty."),
        (bool(child_argv), "No command given. Use: heavy-slot run <agent> <job> -- <command...>"),
    ):
        if not ok:
            _err(err_msg)
            return EXIT_USAGE

    folder, wrapper_pid, is_win = resolve_dir(directory), os.getpid(), _is_windows()
    saved_handlers: dict[int, object] = {}
    child_ref: list[subprocess.Popen] = []
    pending_signals: list[int] = []
    spawn_phase = [False]

    def _deliver_signal_to_child(signum: int, child: subprocess.Popen) -> None:
        # In default POSIX foreground mode, the terminal driver already sends SIGINT to the group.
        if signum == signal.SIGINT and not isolate_session and _in_terminal_foreground_group():
            return
        try:
            child.send_signal(signum)
        except OSError:
            pass

    def _on_signal(signum: int, _frame: object) -> None:
        if is_win:
            if not spawn_phase[0]:
                pending_signals.append(signum)
        elif child_ref:
            _deliver_signal_to_child(signum, child_ref[0])
        else:
            pending_signals.append(signum)

    # Install handlers BEFORE identity lookup, acquire, and spawn so startup signals cannot kill us.
    if threading.current_thread() is threading.main_thread():
        for sig_name in (("SIGINT", "SIGBREAK") if is_win else ("SIGINT", "SIGTERM")):
            sig = getattr(signal, sig_name, None)
            if sig is not None:
                saved_handlers[sig] = signal.getsignal(sig)
                signal.signal(sig, _on_signal)

    lease_id: str | None = None
    seat_num: int | None = None
    try:
        try:
            wrapper_info = identity_fn(wrapper_pid)
        except UnsupportedPlatformError as exc:
            _err(str(exc))
            return EXIT_USAGE
        if pending_signals:
            _err("Interrupted before acquiring the heavy-job seat.")
            return 128 + int(pending_signals[0])

        res = acquire(
            clean_agent, clean_job, directory=folder, pid=wrapper_pid,
            pid_started=wrapper_info.started, pid_start_ticks=wrapper_info.start_ticks,
            launching=True, now=now, mono_fn=mono_fn, mem_fn=mem_fn,
            identity_fn=identity_fn, boot_fn=boot_fn, mutex_fn=mutex_fn, config=config,
        )
        if res.code != EXIT_OK:
            _err(res.message)
            return res.code

        assert res.lease_id is not None
        lease_id, seat_num = res.lease_id, res.seat

        def _release_cmd() -> str:
            return format_cli_command("release", clean_agent, lease_id, folder=folder)

        _err(
            f"Acquired seat {seat_num} of the heavy-job slot for {clean_agent} ({clean_job}), "
            f"lease ID {lease_id}. The wrapper will release this seat automatically when the "
            f"command exits; only run `{_release_cmd()}` manually if the wrapper ends abnormally "
            "after the job is no longer running."
        )
        if res.warning:
            _err(res.warning)

        def _release_before_run(ok_msg: str, fail_prefix: str) -> None:
            rel_err = release(clean_agent, lease_id, directory=folder, mutex_fn=mutex_fn)
            if rel_err.code == EXIT_OK:
                _err(ok_msg)
            else:
                _err(
                    f"{fail_prefix} could not release seat {seat_num} cleanly "
                    f"({rel_err.message}). Inspect status or run: {_release_cmd()}"
                )

        def _abort_before_spawn() -> int:
            sig_num = int(pending_signals[0])
            _release_before_run(
                "Interrupted before starting the job; released the heavy-job seat.",
                "Interrupted before starting the job, but",
            )
            return 128 + sig_num

        if pending_signals:
            return _abort_before_spawn()
        exe = shutil.which(child_argv[0]) or child_argv[0]
        if pending_signals:
            return _abort_before_spawn()

        spawn_phase[0] = True
        if pending_signals:
            spawn_phase[0] = False
            return _abort_before_spawn()
        try:
            popen_kw = {"start_new_session": True} if not is_win and isolate_session else {}
            child = popen_fn([exe, *child_argv[1:]], **popen_kw)
        except OSError as exc:
            _release_before_run(
                f"Could not start the job: {exc}", f"Could not start the job ({exc}), and"
            )
            return EXIT_USAGE

        child_ref.append(child)
        if not is_win:
            while pending_signals:
                _deliver_signal_to_child(pending_signals.pop(0), child)

        try:
            child_info = identity_fn(child.pid)
        except UnsupportedPlatformError:
            child_info = wrapper_info
        attach_pid = child.pid
        attempts = max(1, ATTACH_CHILD_RETRIES)
        for attempt in range(attempts):
            if attach_child(lease_id, attach_pid, child_info, directory=folder, mutex_fn=mutex_fn):
                break
            if attempt + 1 < attempts:
                time.sleep(ATTACH_CHILD_RETRY_DELAY)
        else:
            _err(
                f"Warning: could not persist child PID {child.pid} on lease {lease_id} after "
                f"{ATTACH_CHILD_RETRIES} attempts; keeping launch reservation until the job "
                "finishes."
            )

        while True:
            try:
                rc = child.wait()
                break
            except KeyboardInterrupt:
                # Never kill or abandon a running child; continue waiting until it exits.
                continue
    finally:
        for sig, prev in saved_handlers.items():
            try:
                signal.signal(sig, prev)  # type: ignore[arg-type]
            except (OSError, ValueError):
                pass

    assert lease_id is not None
    rel = release(clean_agent, lease_id, directory=folder, mutex_fn=mutex_fn)
    if rel.code != EXIT_OK:
        rec_cmd = format_cli_command("release", clean_agent, lease_id, folder=folder)
        _err(
            f"Could not release seat {seat_num} cleanly ({rel.message}). "
            f"Once the job is confirmed stopped, inspect status or run: {rec_cmd}"
        )
    code = int(rc)
    return 128 + (-code) if not is_win and code < 0 else code


# --------------------------------------------------------------------------- status text formatting


def _seat_line(seat: dict, max_holders: int) -> str:
    number, record, state = seat["seat"], seat.get("holder"), seat["state"]
    if state == "corrupt":
        return f"Seat {number}: UNREADABLE / INVALID. {seat['why']}"
    warn_text = f" [WARNING: {seat['warning']}]" if seat.get("warning") else ""
    if state == "held":
        if isinstance(record, dict) and not record.get("corrupt"):
            age = seat.get("age_minutes")
            age_text = f", {age} minutes so far" if age is not None else ""
            since = _clock(record.get("acquired_at"))
            return f"Seat {number}: {_who(record)} since {since}{age_text}.{warn_text}"
        return f"Seat {number}: {seat['why']}"
    if number > max_holders:
        why = "draining" if max_holders == 0 else "only one heavy job at a time now"
        return f"Seat {number}: closed ({why})."
    if state == "stale":
        return f"Seat {number}: free to take over. {seat['why']}{warn_text}"
    return f"Seat {number}: free."


def _append_memory_and_warnings(lines: list[str], info: dict) -> None:
    if info.get("free_gb") is None:
        lines.append("Free memory: cannot be read.")
    else:
        lines.append(f"Free memory: {info['free_gb']:.1f} of {info['total_gb']:.1f} GiB.")
    if info.get("commit_free_gb") is not None and info.get("commit_total_gb") is not None:
        lines.append(
            f"Available commit charge: {info['commit_free_gb']:.1f} of "
            f"{info['commit_total_gb']:.1f} GiB (informational)."
        )
    warnings = info.get("warnings") or []
    if warnings:
        lines.append("Warnings:")
        lines.extend(f"  - {item}" for item in warnings)


def format_status(info: dict) -> str:
    """Format a ``status()`` dictionary into plain-English text."""
    if info.get("state") == "unknown" or info.get("snapshot_consistent") is False:
        lines = [
            "The heavy-job slot status is UNKNOWN "
            "(could not lock state; do not assume the slot is clear or drained)."
        ]
        _append_memory_and_warnings(lines, info)
        return "\n".join(lines)

    max_holders = int(info.get("max_holders") or 0)
    seats = info.get("seats") or []
    in_use = int(info.get("seats_in_use") or 0)
    occ = f"; {in_use} of {max_holders} seats in use" if in_use else ""

    if info.get("draining"):
        reason = f" ({info['drain_reason']})" if info.get("drain_reason") else ""
        label, count = (
            ("DRAINED", "0 seats in use")
            if info.get("drained")
            else ("DRAINING", f"{in_use} seat(s) still in use")
        )
        header = f"The heavy-job slot is {label}{reason} ({count}; no new jobs admitted)."
    elif info.get("state") == "corrupt":
        header = f"The heavy-job slot is BLOCKED (unreadable seat file; failing closed{occ})."
    elif info.get("waiters_corrupt") or info.get("config_error") or info.get("free_gb") is None:
        reasons = [
            label for flag, label in (
                (info.get("waiters_corrupt"), "damaged waiter queue"),
                (info.get("config_error"), "invalid configuration"),
                (info.get("free_gb") is None, "memory cannot be verified"),
            ) if flag
        ]
        header = (
            f"The heavy-job slot is BLOCKED ({', '.join(reasons)}; "
            f"admissions failing closed{occ}; see warnings)."
        )
    elif in_use:
        header = f"The heavy-job slot is in use ({in_use} of {max_holders} seats)."
    else:
        header = "The heavy-job slot is free."

    lines = [header, *(_seat_line(seat, max_holders) for seat in seats)]
    waiting = info.get("waiters") or []
    if waiting:
        names = ", ".join(
            f"{w.get('agent')} ({w.get('job') or 'a job'}, since {_clock(w.get('since'))})"
            for w in waiting
        )
        lines.append(f"In line: {names}.")

    jobs = "job" if max_holders == 1 else "jobs"
    limit = f"At most {max_holders} heavy {jobs} at once ({info.get('max_why')})."
    if max_holders >= 2:
        second_gb = float(info.get("second_seat_min_free_gb") or 0)
        limit += f" A second job needs {second_gb:.0f} GiB free."
    lines.append(f"{limit} To change it, write 0, 1, or 2 into {info.get('max_file')}.")
    _append_memory_and_warnings(lines, info)
    return "\n".join(lines)


# --------------------------------------------------------------------------- argument parser & main


def build_parser() -> argparse.ArgumentParser:
    fmt = argparse.RawDescriptionHelpFormatter
    parser = argparse.ArgumentParser(
        prog="heavy-slot",
        description=(
            "Coordinate up to two memory-heavy jobs at once on a single host, from different "
            "agents, with fair turns, read-only liveness, and safe drain."
        ),
        epilog=EPILOG, formatter_class=fmt,
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    def add(name: str, help_text: str, **kwargs: object) -> argparse.ArgumentParser:
        sub_p = sub.add_parser(
            name, help=help_text, epilog=EPILOG, formatter_class=fmt,
            **kwargs,  # type: ignore[arg-type]
        )
        sub_p.add_argument("--dir", default=None, help=f"state directory (overrides ${ENV_DIR})")
        return sub_p

    p_acq = add("acquire", "acquire a seat and print its lease ID")
    p_acq.add_argument("agent")
    p_acq.add_argument("job")
    p_acq.add_argument(
        "--pid", type=int, default=None, help="process holding the seat (recommended)"
    )
    p_acq.add_argument("--json", action="store_true", help="output JSON")

    p_rel = add("release", "release a seat using its lease ID")
    p_rel.add_argument("agent")
    p_rel.add_argument(
        "lease_id_pos", nargs="?", default=None, metavar="lease_id", help="lease ID from acquire"
    )
    p_rel.add_argument(
        "--lease-id", dest="lease_id_opt", default=None, help="lease ID from acquire"
    )

    add("status", "show seats, queue, drain state, and available memory").add_argument(
        "--json", action="store_true", help="output JSON"
    )
    p_run = add(
        "run", "acquire a seat, run a foreground command, and release when it exits",
        usage="heavy-slot run [--dir DIR] [--isolate-session] agent job -- command [arg ...]",
        description=(
            "Wrapper options such as --dir and --isolate-session may appear anywhere before `--`; "
            "everything after `--` is the command."
        ),
    )
    p_run.add_argument(
        "--isolate-session", action="store_true",
        help=(
            "on POSIX, start the wrapped command in its own session "
            "(opt-in; disables /dev/tty inheritance)"
        ),
    )
    p_run.add_argument("agent")
    p_run.add_argument("job")

    p_drain = add("drain", "stop new admissions while letting running jobs finish")
    p_drain.add_argument("--reason", default="", help="optional reason shown in status")
    p_drain.add_argument("--json", action="store_true", help="output JSON")

    add("resume", "clear drain mode and resume admissions").add_argument(
        "--json", action="store_true", help="output JSON"
    )
    add(
        "repair-queue", "back up a damaged waiter queue file and reset to an empty queue"
    ).add_argument("--json", action="store_true", help="output JSON")
    return parser


def _split_run_argv(raw_argv: list[str]) -> tuple[list[str], list[str]]:
    """Split ``run`` arguments at the first ``--`` delimiter so command args pass verbatim."""
    idx = 1
    while idx < len(raw_argv):
        if raw_argv[idx] == "--dir" and idx + 1 < len(raw_argv):
            idx += 2
            continue
        if raw_argv[idx] == "--":
            return raw_argv[:idx], raw_argv[idx + 1 :]
        idx += 1
    return raw_argv, []


def _emit_action(res: ActionResult, as_json: bool) -> int:
    if as_json:
        payload = {"ok": res.code == EXIT_OK, "code": res.code, "message": res.message}
        print(json.dumps(payload, indent=2))
    else:
        (print if res.code == EXIT_OK else _err)(res.message)
    return res.code


def main(argv: list[str] | None = None) -> int:
    raw_argv = list(sys.argv[1:] if argv is None else argv)
    left, run_command = (
        _split_run_argv(raw_argv) if raw_argv and raw_argv[0] == "run" else (raw_argv, [])
    )
    args = build_parser().parse_args(left)
    try:
        ensure_supported_platform()
        if args.cmd == "acquire":
            res = acquire(args.agent, args.job, directory=args.dir, pid=args.pid)
            if args.json:
                payload = {
                    "ok": res.code == EXIT_OK, "code": res.code, "lease_id": res.lease_id,
                    "seat": res.seat, "message": res.message, "warning": res.warning,
                }
                print(json.dumps(payload, indent=2, sort_keys=True))
            else:
                (print if res.code == EXIT_OK else _err)(res.message)
            if res.warning:
                _err(res.warning)
            return res.code
        if args.cmd == "release":
            if args.lease_id_pos and args.lease_id_opt and args.lease_id_pos != args.lease_id_opt:
                _err(
                    "Provide lease_id either positionally or via --lease-id, "
                    "not two different values."
                )
                return EXIT_USAGE
            lease_id = args.lease_id_opt or args.lease_id_pos or ""
            return _emit_action(release(args.agent, lease_id, directory=args.dir), as_json=False)
        if args.cmd == "status":
            info = status(directory=args.dir)
            print(json.dumps(info, indent=2, sort_keys=True) if args.json else format_status(info))
            if not info.get("snapshot_consistent", True) or info.get("state") == "unknown":
                return int(info.get("exit_code") or EXIT_WAIT_BUSY)
            return EXIT_OK
        actions = {
            "drain": lambda: drain(args.reason, directory=args.dir),
            "resume": lambda: resume(directory=args.dir),
            "repair-queue": lambda: repair_queue(directory=args.dir),
        }
        if args.cmd in actions:
            return _emit_action(actions[args.cmd](), args.json)
        return run(
            args.agent, args.job, run_command,
            directory=args.dir, isolate_session=args.isolate_session,
        )
    except UnsupportedPlatformError as exc:
        _err(str(exc))
        return EXIT_USAGE


if __name__ == "__main__":
    raise SystemExit(main())
