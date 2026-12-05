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
    HostBoot,
    IdentityFn,
    MemoryReader,
    UnsupportedPlatformError,
    ensure_supported_platform,
    host_boot_identity,
    process_identity,
)
from heavy_job_slot._state import ENV_DIR, file_mutex, format_cli_command, resolve_dir
from heavy_job_slot.core import (
    EXIT_OK,
    EXIT_USAGE,
    EXIT_WAIT_BUSY,
    MAX_NAME,
    SlotConfig,
    _clock,
    _who,
    acquire,
    attach_child,
    drain,
    release,
    repair_queue,
    resume,
    status,
)

EPILOG = f"""exit codes:
  0   done (seat acquired, released, status shown, drain/resume updated, or child exited 0)
  1   not your seat: wrong agent or lease ID; nothing changed
  2   bad command, invalid arguments, unsupported platform, or job command could not be started
  75  wait: no free seat, not enough memory for a second job, another agent's turn, draining, or busy
  76  wait: not enough free memory (default floor: 8 GiB)
  77  cannot check memory or corrupt/invalid state file: do not start the job

Up to 2 heavy jobs from 2 different agents may run at once. The second job needs 20 GiB free by default.
To cap concurrency to 1 (or 0 to drain), write 0, 1, or 2 into {MAX_NAME} in the state folder,
or use `heavy-slot drain` / `heavy-slot resume`. Process-backed leases stay held while the job is alive."""


def _say(text: str) -> None:
    print(text)


def _err(text: str) -> None:
    print(text, file=sys.stderr)


# --------------------------------------------------------------------------- foreground runner

ATTACH_CHILD_RETRIES = 4
ATTACH_CHILD_RETRY_DELAY = 0.1


def _is_windows() -> bool:
    return os.name == "nt"


def _in_terminal_foreground_group() -> bool:
    """Return True if this POSIX process belongs to its controlling terminal's foreground process group.

    Checks ``/dev/tty`` via ``os.tcgetpgrp`` rather than ``isatty()`` on stdio, so redirecting
    stdin/stdout/stderr does not misclassify a foreground terminal process.
    """
    if _is_windows():
        return False
    if not hasattr(os, "tcgetpgrp") or not hasattr(os, "getpgrp"):
        return False
    flags = os.O_RDONLY | getattr(os, "O_NOCTTY", 0)
    try:
        fd = os.open("/dev/tty", flags)
    except OSError:
        return False
    try:
        fg_pgrp = os.tcgetpgrp(fd)
        return fg_pgrp > 0 and os.getpgrp() == fg_pgrp
    except OSError:
        return False
    finally:
        os.close(fd)


def _attach_child_with_retry(
    lease_id: str,
    child_pid: int,
    child_info: object,
    *,
    directory: Path,
    mutex_fn: Callable,
    attempts: int = ATTACH_CHILD_RETRIES,
    delay: float = ATTACH_CHILD_RETRY_DELAY,
) -> bool:
    for attempt in range(max(1, attempts)):
        if attach_child(lease_id, child_pid, child_info, directory=directory, mutex_fn=mutex_fn):
            return True
        if attempt + 1 < attempts:
            time.sleep(delay)
    return False


def run(
    agent: str,
    job: str,
    child_argv: list[str],
    *,
    directory: str | Path | None = None,
    now: datetime | None = None,
    mono_fn: Callable[[], float] | None = None,
    mem_fn: MemoryReader | None = None,
    identity_fn: IdentityFn = process_identity,
    boot_fn: Callable[[], HostBoot] = host_boot_identity,
    mutex_fn: Callable = file_mutex,
    config: SlotConfig | None = None,
    popen_fn: Callable[..., subprocess.Popen] = subprocess.Popen,
    isolate_session: bool = False,
) -> int:
    """Acquire a seat, run ``child_argv`` via ``Popen``, wait for it, then release by lease ID.

    Tracks both wrapper and child process identity, preserves the caller's terminal session by
    default on POSIX (so ``/dev/tty`` and foreground Ctrl+C work as expected; pass
    ``isolate_session=True`` to opt into ``start_new_session=True``), and never terminates or
    kills the child on its own.

    Signal behavior:
    - Before the child is spawned, SIGINT/SIGTERM aborts startup, releases any acquired seat,
      does not start the command, and exits ``128 + signum``.
    - Once spawning starts, queued startup signals and steady-state signals use one delivery rule:
      in default POSIX mode (``isolate_session=False``), SIGINT is suppressed when the wrapper
      belongs to the controlling terminal's foreground process group (because the terminal driver
      already delivers Ctrl+C to the group); SIGTERM, non-foreground SIGINT, and signals under
      ``isolate_session=True`` are forwarded to the child once.
    """
    clean_agent = str(agent).strip() if agent is not None else ""
    clean_job = str(job).strip() if job is not None else ""
    if not clean_agent:
        _err("Agent name must not be empty.")
        return EXIT_USAGE
    if not clean_job:
        _err("Job name must not be empty.")
        return EXIT_USAGE
    if not child_argv:
        _err("No command given. Use: heavy-slot run <agent> <job> -- <command...>")
        return EXIT_USAGE

    folder = resolve_dir(directory)
    wrapper_pid = os.getpid()
    is_win = _is_windows()

    in_main_thread = threading.current_thread() is threading.main_thread()
    saved_handlers: dict[int, object] = {}
    child_ref: list[subprocess.Popen] = []
    pending_signals: list[int] = []
    spawn_phase = [False]

    def _deliver_signal_to_child(signum: int, child: subprocess.Popen) -> None:
        # Single delivery rule for both startup-queued and steady-state POSIX signals:
        # in default mode, when in the controlling terminal's foreground process group,
        # the terminal driver already broadcasts SIGINT to the group (including the child).
        if signum == signal.SIGINT and not isolate_session and _in_terminal_foreground_group():
            return
        try:
            child.send_signal(signum)
        except OSError:
            pass

    def _install_signal_handlers() -> None:
        if not in_main_thread:
            return
        if is_win:
            # Windows console delivers CTRL+C / CTRL+BREAK to the child process group directly.
            # Keep the wrapper alive once launch begins so it waits for the child and releases cleanly.
            def _win_handler(signum: int, _frame: object) -> None:
                if not spawn_phase[0]:
                    pending_signals.append(signum)

            for sig_name in ("SIGINT", "SIGBREAK"):
                sig = getattr(signal, sig_name, None)
                if sig is not None:
                    saved_handlers[sig] = signal.getsignal(sig)
                    signal.signal(sig, _win_handler)
        else:
            def _posix_handler(signum: int, _frame: object) -> None:
                if child_ref:
                    _deliver_signal_to_child(signum, child_ref[0])
                else:
                    pending_signals.append(signum)

            for sig_name in ("SIGINT", "SIGTERM"):
                sig = getattr(signal, sig_name, None)
                if sig is not None:
                    saved_handlers[sig] = signal.getsignal(sig)
                    signal.signal(sig, _posix_handler)

    def _restore_signal_handlers() -> None:
        for sig, prev in saved_handlers.items():
            try:
                signal.signal(sig, prev)  # type: ignore[arg-type]
            except (OSError, ValueError):
                pass

    # Install handlers BEFORE identity lookup, acquire, and spawn so startup signals cannot kill the wrapper.
    _install_signal_handlers()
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
            clean_agent,
            clean_job,
            directory=folder,
            pid=wrapper_pid,
            pid_started=wrapper_info.started,
            pid_start_ticks=wrapper_info.start_ticks,
            launching=True,
            now=now,
            mono_fn=mono_fn,
            mem_fn=mem_fn,
            identity_fn=identity_fn,
            boot_fn=boot_fn,
            mutex_fn=mutex_fn,
            config=config,
        )
        if res.code != EXIT_OK:
            _err(res.message)
            return res.code

        assert res.lease_id is not None
        lease_id = res.lease_id
        seat_num = res.seat
        release_cmd = format_cli_command("release", clean_agent, lease_id, folder=folder)
        _err(
            f"Acquired seat {seat_num} of the heavy-job slot for {clean_agent} ({clean_job}), "
            f"lease ID {lease_id}. The wrapper will release this seat automatically when the command exits; "
            f"only run `{release_cmd}` manually if the wrapper ends abnormally "
            "after the job is no longer running."
        )
        if res.warning:
            _err(res.warning)

        def _abort_before_spawn() -> int:
            sig_num = int(pending_signals[0])
            rel_cancel = release(clean_agent, lease_id, directory=folder, mutex_fn=mutex_fn)
            if rel_cancel.code == EXIT_OK:
                _err("Interrupted before starting the job; released the heavy-job seat.")
            else:
                rec_cmd = format_cli_command("release", clean_agent, lease_id, folder=folder)
                _err(
                    f"Interrupted before starting the job, but could not release seat {seat_num} cleanly "
                    f"({rel_cancel.message}). Inspect status or run: {rec_cmd}"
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
            if not is_win and isolate_session:
                child = popen_fn([exe, *child_argv[1:]], start_new_session=True)
            else:
                child = popen_fn([exe, *child_argv[1:]])
        except OSError as exc:
            rel_err = release(clean_agent, lease_id, directory=folder, mutex_fn=mutex_fn)
            if rel_err.code == EXIT_OK:
                _err(f"Could not start the job: {exc}")
            else:
                rec_cmd = format_cli_command("release", clean_agent, lease_id, folder=folder)
                _err(
                    f"Could not start the job ({exc}), and could not release seat {seat_num} cleanly "
                    f"({rel_err.message}). Inspect status or run: {rec_cmd}"
                )
            return EXIT_USAGE

        child_ref.append(child)
        if not is_win:
            while pending_signals:
                sig = pending_signals.pop(0)
                _deliver_signal_to_child(sig, child)

        try:
            child_info = identity_fn(child.pid)
        except UnsupportedPlatformError:
            child_info = wrapper_info
        if not _attach_child_with_retry(
            lease_id,
            child.pid,
            child_info,
            directory=folder,
            mutex_fn=mutex_fn,
        ):
            _err(
                f"Warning: could not persist child PID {child.pid} on lease {lease_id} after "
                f"{ATTACH_CHILD_RETRIES} attempts; keeping launch reservation until the job finishes."
            )

        while True:
            try:
                rc = child.wait()
                break
            except KeyboardInterrupt:
                # Never kill or abandon a running child; continue waiting until it exits.
                continue
    finally:
        _restore_signal_handlers()

    assert lease_id is not None
    rel = release(clean_agent, lease_id, directory=folder, mutex_fn=mutex_fn)
    if rel.code != EXIT_OK:
        release_cmd = format_cli_command("release", clean_agent, lease_id, folder=folder)
        _err(
            f"Could not release seat {seat_num} cleanly ({rel.message}). "
            f"Once the job is confirmed stopped, inspect status or run: {release_cmd}"
        )
    code = int(rc)
    if not is_win and code < 0:
        return 128 + (-code)
    return code


# --------------------------------------------------------------------------- status text formatting


def _seat_line(seat: dict, max_holders: int) -> str:
    number, record = seat["seat"], seat.get("holder")
    state = seat["state"]
    if state == "corrupt":
        return f"Seat {number}: UNREADABLE / INVALID. {seat['why']}"
    if state == "held":
        if isinstance(record, dict) and not record.get("corrupt"):
            age = seat.get("age_minutes")
            age_text = f", {age} minutes so far" if age is not None else ""
            warn_text = f" [WARNING: {seat['warning']}]" if seat.get("warning") else ""
            return f"Seat {number}: {_who(record)} since {_clock(record.get('acquired_at'))}{age_text}.{warn_text}"
        return f"Seat {number}: {seat['why']}"
    if number > max_holders:
        if max_holders == 0:
            return f"Seat {number}: closed (draining)."
        return f"Seat {number}: closed (only one heavy job at a time now)."
    if state == "stale":
        warn_text = f" [WARNING: {seat['warning']}]" if seat.get("warning") else ""
        return f"Seat {number}: free to take over. {seat['why']}{warn_text}"
    return f"Seat {number}: free."


def format_status(info: dict) -> str:
    """Format a ``status()`` dictionary into plain-English text."""
    if info.get("state") == "unknown" or info.get("snapshot_consistent") is False:
        lines = [
            "The heavy-job slot status is UNKNOWN (could not lock state; do not assume the slot is clear or drained)."
        ]
        if info.get("free_gb") is None:
            lines.append("Free memory: cannot be read.")
        else:
            lines.append(f"Free memory: {info['free_gb']:.1f} of {info['total_gb']:.1f} GiB.")
        if info.get("commit_free_gb") is not None and info.get("commit_total_gb") is not None:
            lines.append(
                f"Available commit charge: {info['commit_free_gb']:.1f} of {info['commit_total_gb']:.1f} GiB "
                "(informational)."
            )
        warnings = info.get("warnings") or []
        if warnings:
            lines.append("Warnings:")
            for item in warnings:
                lines.append(f"  - {item}")
        return "\n".join(lines)

    max_holders = int(info.get("max_holders") or 0)
    seats = info.get("seats") or []
    in_use = int(info.get("seats_in_use") or 0)
    draining = bool(info.get("draining"))
    drained = bool(info.get("drained"))

    if draining:
        reason = f" ({info['drain_reason']})" if info.get("drain_reason") else ""
        if drained:
            header = f"The heavy-job slot is DRAINED{reason} (0 seats in use; no new jobs admitted)."
        else:
            header = f"The heavy-job slot is DRAINING{reason} ({in_use} seat(s) still in use; no new jobs admitted)."
    elif info.get("state") == "corrupt":
        occ = f"; {in_use} of {max_holders} seats in use" if in_use else ""
        header = f"The heavy-job slot is BLOCKED (unreadable seat file; failing closed{occ})."
    elif info.get("waiters_corrupt") or info.get("config_error") or info.get("free_gb") is None:
        reasons = []
        if info.get("waiters_corrupt"):
            reasons.append("damaged waiter queue")
        if info.get("config_error"):
            reasons.append("invalid configuration")
        if info.get("free_gb") is None:
            reasons.append("memory cannot be verified")
        detail = ", ".join(reasons)
        occ = f"; {in_use} of {max_holders} seats in use" if in_use else ""
        header = f"The heavy-job slot is BLOCKED ({detail}; admissions failing closed{occ}; see warnings)."
    elif in_use:
        header = f"The heavy-job slot is in use ({in_use} of {max_holders} seats)."
    else:
        header = "The heavy-job slot is free."

    lines = [header]
    lines += [_seat_line(seat, max_holders) for seat in seats]

    waiting = info.get("waiters") or []
    if waiting:
        names = ", ".join(
            f"{w.get('agent')} ({w.get('job') or 'a job'}, since {_clock(w.get('since'))})" for w in waiting
        )
        lines.append(f"In line: {names}.")

    if max_holders == 0:
        limit = f"At most 0 heavy jobs at once ({info.get('max_why')})."
    else:
        jobs = "job" if max_holders == 1 else "jobs"
        limit = f"At most {max_holders} heavy {jobs} at once ({info.get('max_why')})."
        if max_holders >= 2:
            limit += f" A second job needs {float(info.get('second_seat_min_free_gb') or 0):.0f} GiB free."
    lines.append(f"{limit} To change it, write 0, 1, or 2 into {info.get('max_file')}.")

    if info.get("free_gb") is None:
        lines.append("Free memory: cannot be read.")
    else:
        lines.append(f"Free memory: {info['free_gb']:.1f} of {info['total_gb']:.1f} GiB.")

    if info.get("commit_free_gb") is not None and info.get("commit_total_gb") is not None:
        lines.append(
            f"Available commit charge: {info['commit_free_gb']:.1f} of {info['commit_total_gb']:.1f} GiB "
            "(informational)."
        )

    warnings = info.get("warnings") or []
    if warnings:
        lines.append("Warnings:")
        for item in warnings:
            lines.append(f"  - {item}")

    return "\n".join(lines)


_status_text = format_status


# --------------------------------------------------------------------------- argument parser & main


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="heavy-slot",
        description=(
            "Coordinate up to two memory-heavy jobs at once on a single host, from different agents, "
            "with fair turns, read-only liveness, and safe drain."
        ),
        epilog=EPILOG,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    def add(name: str, help_text: str) -> argparse.ArgumentParser:
        p = sub.add_parser(name, help=help_text, epilog=EPILOG, formatter_class=argparse.RawDescriptionHelpFormatter)
        p.add_argument("--dir", default=None, help=f"state directory (overrides ${ENV_DIR})")
        return p

    p_acq = add("acquire", "acquire a seat and print its lease ID")
    p_acq.add_argument("agent")
    p_acq.add_argument("job")
    p_acq.add_argument("--pid", type=int, default=None, help="process holding the seat (recommended)")
    p_acq.add_argument("--json", action="store_true", help="output JSON")

    p_rel = add("release", "release a seat using its lease ID")
    p_rel.add_argument("agent")
    p_rel.add_argument("lease_id_pos", nargs="?", default=None, metavar="lease_id", help="lease ID from acquire")
    p_rel.add_argument("--lease-id", dest="lease_id_opt", default=None, help="lease ID from acquire")

    p_stat = add("status", "show seats, queue, drain state, and available memory")
    p_stat.add_argument("--json", action="store_true", help="output JSON")

    p_run = sub.add_parser(
        "run",
        help="acquire a seat, run a foreground command, and release when it exits",
        usage="heavy-slot run [--dir DIR] [--isolate-session] agent job -- command [arg ...]",
        description=(
            "Wrapper options such as --dir and --isolate-session may appear anywhere before `--`; "
            "everything after `--` is the command."
        ),
        epilog=EPILOG,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p_run.add_argument("--dir", default=None, help=f"state directory (overrides ${ENV_DIR})")
    p_run.add_argument(
        "--isolate-session",
        action="store_true",
        help="on POSIX, start the wrapped command in its own session (opt-in; disables /dev/tty inheritance)",
    )
    p_run.add_argument("agent")
    p_run.add_argument("job")

    p_drain = add("drain", "stop new admissions while letting running jobs finish")
    p_drain.add_argument("--reason", default="", help="optional reason shown in status")
    p_drain.add_argument("--json", action="store_true", help="output JSON")

    p_resume = add("resume", "clear drain mode and resume admissions")
    p_resume.add_argument("--json", action="store_true", help="output JSON")

    p_repair = add("repair-queue", "back up a damaged waiter queue file and reset to an empty queue")
    p_repair.add_argument("--json", action="store_true", help="output JSON")

    return parser


def _split_run_argv(raw_argv: list[str]) -> tuple[list[str], list[str]]:
    """Split ``run`` arguments at the first ``--`` command delimiter.

    Wrapper options (such as ``--dir``) are parsed on the left; everything on the right is
    preserved verbatim as the wrapped command argv.
    """
    i = 1
    while i < len(raw_argv):
        tok = raw_argv[i]
        if tok == "--dir" and i + 1 < len(raw_argv):
            i += 2
            continue
        if tok == "--":
            return raw_argv[:i], raw_argv[i + 1 :]
        i += 1
    return raw_argv, []


def main(argv: list[str] | None = None) -> int:
    raw_argv = list(sys.argv[1:] if argv is None else argv)
    run_command: list[str] = []
    if raw_argv and raw_argv[0] == "run":
        left, run_command = _split_run_argv(raw_argv)
        args = build_parser().parse_args(left)
    else:
        args = build_parser().parse_args(raw_argv)
    try:
        ensure_supported_platform()
        if args.cmd == "acquire":
            res = acquire(args.agent, args.job, directory=args.dir, pid=args.pid)
            if args.json:
                payload = {
                    "ok": res.code == EXIT_OK,
                    "code": res.code,
                    "lease_id": res.lease_id,
                    "seat": res.seat,
                    "message": res.message,
                    "warning": res.warning,
                }
                _say(json.dumps(payload, indent=2, sort_keys=True))
                if res.warning:
                    _err(res.warning)
            else:
                (_say if res.code == EXIT_OK else _err)(res.message)
                if res.warning:
                    _err(res.warning)
            return res.code

        if args.cmd == "release":
            if args.lease_id_pos and args.lease_id_opt and args.lease_id_pos != args.lease_id_opt:
                _err("Provide lease_id either positionally or via --lease-id, not two different values.")
                return EXIT_USAGE
            lease_id = args.lease_id_opt or args.lease_id_pos or ""
            res = release(args.agent, lease_id, directory=args.dir)
            (_say if res.code == EXIT_OK else _err)(res.message)
            return res.code

        if args.cmd == "status":
            info = status(directory=args.dir)
            _say(json.dumps(info, indent=2, sort_keys=True) if args.json else format_status(info))
            if not info.get("snapshot_consistent", True) or info.get("state") == "unknown":
                return int(info.get("exit_code") or EXIT_WAIT_BUSY)
            return EXIT_OK

        if args.cmd == "drain":
            res = drain(args.reason, directory=args.dir)
            if args.json:
                _say(json.dumps({"ok": res.code == EXIT_OK, "code": res.code, "message": res.message}, indent=2))
            else:
                (_say if res.code == EXIT_OK else _err)(res.message)
            return res.code

        if args.cmd == "resume":
            res = resume(directory=args.dir)
            if args.json:
                _say(json.dumps({"ok": res.code == EXIT_OK, "code": res.code, "message": res.message}, indent=2))
            else:
                (_say if res.code == EXIT_OK else _err)(res.message)
            return res.code

        if args.cmd == "repair-queue":
            res = repair_queue(directory=args.dir)
            if args.json:
                _say(json.dumps({"ok": res.code == EXIT_OK, "code": res.code, "message": res.message}, indent=2))
            else:
                (_say if res.code == EXIT_OK else _err)(res.message)
            return res.code

        return run(args.agent, args.job, run_command, directory=args.dir, isolate_session=args.isolate_session)
    except UnsupportedPlatformError as exc:
        _err(str(exc))
        return EXIT_USAGE


if __name__ == "__main__":
    raise SystemExit(main())
