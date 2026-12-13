"""Regression tests for Slim Round 2 review findings (R1-R12 and M1-M8)."""

from __future__ import annotations

import builtins
import json
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

import heavy_job_slot as hjs
from heavy_job_slot import _platform, _state, cli, core

T0 = datetime(2026, 6, 1, 12, 0, 0, tzinfo=timezone.utc)
BOOT_1 = hjs.HostBoot(platform="windows", boot_id="boot-r2-1")


def _mem_gb(free_gb: float, total_gb: float = 64.0):
    def _reader():
        return hjs.MemoryReading(
            avail_bytes=int(free_gb * hjs.GIB),
            total_bytes=int(total_gb * hjs.GIB),
        )

    return _reader


# --------------------------------------------------------------------------- R1


def test_r1_default_dir_reads_platform_env_before_home(tmp_path, monkeypatch):
    """R1: LOCALAPPDATA / XDG_STATE_HOME must win without calling Path.home()."""
    monkeypatch.delenv(hjs.ENV_DIR, raising=False)

    def broken_home():
        raise RuntimeError("Could not determine home directory.")

    monkeypatch.setattr(Path, "home", staticmethod(broken_home))

    win_base = tmp_path / "win-local"
    monkeypatch.setattr(_state.sys, "platform", "win32")
    monkeypatch.setenv("LOCALAPPDATA", str(win_base))
    assert _state.default_dir() == win_base / "heavy-job-slot"

    res = hjs.acquire("agent-a", "build", now=T0, mem_fn=_mem_gb(32), boot_fn=lambda: BOOT_1)
    assert res.code == hjs.EXIT_OK

    posix_base = tmp_path / "xdg-state"
    monkeypatch.setattr(_state.sys, "platform", "linux")
    monkeypatch.setenv("XDG_STATE_HOME", str(posix_base))
    assert _state.default_dir() == posix_base / "heavy-job-slot"


# --------------------------------------------------------------------------- R2


def test_r2_flock_import_oserror_returns_77_immediately(tmp_path, monkeypatch):
    """R2: OSError importing msvcrt/fcntl is not lock contention (exit 77, no retry)."""
    target_mod = "msvcrt" if os.name == "nt" else "fcntl"
    real_import = builtins.__import__
    sleeps: list[float] = []

    def fail_lock_import(name, *args, **kwargs):
        if name == target_mod:
            raise OSError(f"simulated {target_mod} load failure")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", fail_lock_import)
    monkeypatch.setattr(_state.time, "sleep", lambda sec: sleeps.append(sec))

    res = hjs.acquire(
        "agent-a",
        "build",
        directory=tmp_path,
        now=T0,
        mem_fn=_mem_gb(32),
        boot_fn=lambda: BOOT_1,
    )
    assert res.code == hjs.EXIT_CANNOT_CHECK == 77
    assert sleeps == []


# --------------------------------------------------------------------------- R3


def test_r3_write_json_retries_replace_and_parent_sync_together(tmp_path, monkeypatch):
    """R3: PermissionError from parent-dir close is retried with replace and uses live sync fn."""
    target = tmp_path / "state.json"
    events: list[str] = []
    sleeps: list[float] = []

    real_fsync = os.fsync
    real_replace = os.replace
    real_open = os.open
    real_close = os.close

    def tracked_fsync(fd):
        events.append("dir_fsync" if fd == 999999 else "file_fsync")
        if fd != 999999:
            real_fsync(fd)

    def tracked_replace(src, dst):
        events.append("replace")
        return real_replace(src, dst)

    def fake_open(path, flags, *args, **kwargs):
        if str(path) == str(tmp_path) and flags == os.O_RDONLY:
            return 999999
        return real_open(path, flags, *args, **kwargs)

    def fake_close(fd):
        if fd == 999999:
            events.append("dir_close_fail")
            raise PermissionError("simulated POSIX dir close EACCES")
        return real_close(fd)

    monkeypatch.setattr(_state.os, "name", "posix")
    monkeypatch.setattr(_state.os, "fsync", tracked_fsync)
    monkeypatch.setattr(_state.os, "replace", tracked_replace)
    monkeypatch.setattr(_state.os, "open", fake_open)
    monkeypatch.setattr(_state.os, "close", fake_close)
    monkeypatch.setattr(_state.time, "sleep", lambda sec: sleeps.append(sec))

    with pytest.raises(FileNotFoundError):
        _state.write_json_atomic(target, {"k": 1})

    assert events == ["file_fsync", "replace", "dir_fsync", "dir_close_fail", "replace"]
    assert sleeps == [pytest.approx(0.05)]

    # Verify write_json_atomic calls the current _state._fsync_parent_dir at write time.
    monkeypatch.undo()
    sync_calls: list[Path] = []
    monkeypatch.setattr(_state, "_fsync_parent_dir", lambda directory: sync_calls.append(directory))
    _state.write_json_atomic(tmp_path / "live-sync.json", {"ok": True})
    assert sync_calls == [tmp_path]


# --------------------------------------------------------------------------- R4 & R12


def test_r4_r12_repair_backup_replace_permission_error_fails_once_and_preserves_queue(
    tmp_path, monkeypatch
):
    """R4/R12: Queue backup does a single replace with original tmp name; PermissionError -> 77."""
    waiters_path = tmp_path / hjs.WAITERS_NAME
    damaged = b'{"version": 2, "waiters": [broken'
    waiters_path.write_bytes(damaged)

    replace_sources: list[str] = []
    sleeps: list[float] = []
    real_replace = os.replace

    def fail_first_backup_replace(src, dst):
        src_path = Path(src)
        dst_path = Path(dst)
        if ".corrupt-" in dst_path.name:
            replace_sources.append(src_path.name)
            if len(replace_sources) == 1:
                raise PermissionError("simulated one-shot backup replace denial")
        return real_replace(src, dst)

    monkeypatch.setattr(_state.os, "replace", fail_first_backup_replace)
    monkeypatch.setattr(_state.time, "sleep", lambda sec: sleeps.append(sec))

    res = hjs.repair_queue(directory=tmp_path, now=T0)
    assert res.code == hjs.EXIT_CANNOT_CHECK == 77
    assert len(replace_sources) == 1
    assert sleeps == []
    assert waiters_path.read_bytes() == damaged
    assert list(tmp_path.glob("*.bak")) == []
    assert list(tmp_path.glob("*.tmp")) == []
    # Original temp pattern: {backup_name}.{pid}.{8-hex-uuid}.tmp (no thread id segment)
    expected_re = re.compile(
        rf"^{re.escape(hjs.WAITERS_NAME)}\.corrupt-\d{{8}}T\d{{6}}Z\.bak\.{os.getpid()}\.[0-9a-f]{{8}}\.tmp$"
    )
    assert expected_re.match(replace_sources[0]), f"unexpected backup tmp name: {replace_sources[0]}"


def test_r12_json_write_retries_first_replace_permission_error_and_syncs_in_order(
    tmp_path, monkeypatch
):
    """R12: JSON atomic write retries first-attempt replace PermissionError with 50ms delay."""
    target = tmp_path / "seat.json"
    events: list[str] = []
    sleeps: list[float] = []
    attempts = {"replace": 0}
    real_replace = os.replace

    def flaky_replace(src, dst):
        if Path(dst) == target:
            attempts["replace"] += 1
            events.append(f"replace-{attempts['replace']}")
            if attempts["replace"] == 1:
                raise PermissionError("simulated sharing violation on replace")
        return real_replace(src, dst)

    def tracked_sync(directory):
        events.append("sync_dir")

    monkeypatch.setattr(_state.os, "replace", flaky_replace)
    monkeypatch.setattr(_state, "_fsync_parent_dir", tracked_sync)
    monkeypatch.setattr(_state.time, "sleep", lambda sec: sleeps.append(sec))

    _state.write_json_atomic(target, {"agent": "agent-a", "version": 2})
    assert attempts["replace"] == 2
    assert sleeps == [pytest.approx(0.05)]
    assert events == ["replace-1", "replace-2", "sync_dir"]
    assert json.loads(target.read_text(encoding="utf-8")) == {"agent": "agent-a", "version": 2}
    assert list(tmp_path.glob("*.tmp")) == []


def test_r12_repair_queue_replace_fsync_unlink_order(tmp_path, monkeypatch):
    """R12: Successful queue repair executes replace -> backup dir fsync -> unlink -> dir fsync."""
    waiters_path = tmp_path / hjs.WAITERS_NAME
    waiters_path.write_bytes(b"not json")

    events: list[str] = []
    real_replace = os.replace
    real_fsync = core._fsync_parent_dir
    real_unlink = core.unlink_retry

    def tracked_replace(src, dst):
        if ".corrupt-" in Path(dst).name:
            events.append("replace")
        return real_replace(src, dst)

    def tracked_fsync(directory):
        events.append("fsync_dir")
        return real_fsync(directory)

    def tracked_unlink(path, *args, **kwargs):
        if Path(path) == waiters_path:
            events.append("unlink")
        return real_unlink(path, *args, **kwargs)

    monkeypatch.setattr(_state.os, "replace", tracked_replace)
    monkeypatch.setattr(core, "_fsync_parent_dir", tracked_fsync)
    monkeypatch.setattr(core, "unlink_retry", tracked_unlink)

    res = hjs.repair_queue(directory=tmp_path, now=T0)
    assert res.code == hjs.EXIT_OK
    assert events == ["replace", "fsync_dir", "unlink", "fsync_dir"]


# --------------------------------------------------------------------------- R5


def test_r5_repair_queue_resolves_directory_once(tmp_path, monkeypatch):
    """R5: Changing HEAVY_SLOT_DIR mid-call must not split lock/read/backup/unlink across dirs."""
    dir_a = tmp_path / "dir-a"
    dir_b = tmp_path / "dir-b"
    dir_a.mkdir()
    dir_b.mkdir()
    (dir_a / hjs.WAITERS_NAME).write_bytes(b'{"version": 2, "waiters": [broken')

    monkeypatch.setenv(hjs.ENV_DIR, str(dir_a))
    real_resolve = core.resolve_dir
    locked_paths: list[Path] = []

    def flipping_resolve(directory):
        resolved = real_resolve(directory)
        monkeypatch.setenv(hjs.ENV_DIR, str(dir_b))
        return resolved

    def tracking_mutex(path, timeout):
        locked_paths.append(Path(path))
        return _state.file_mutex(path, timeout)

    monkeypatch.setattr(core, "resolve_dir", flipping_resolve)

    res = hjs.repair_queue(directory=None, now=T0, mutex_fn=tracking_mutex)
    assert res.code == hjs.EXIT_OK
    assert locked_paths == [dir_a / hjs.MUTEX_NAME]
    assert not (dir_a / hjs.WAITERS_NAME).exists()
    assert len(list(dir_a.glob(f"{hjs.WAITERS_NAME}.corrupt-*.bak"))) == 1
    assert list(dir_b.iterdir()) == []


# --------------------------------------------------------------------------- R6


def test_r6_resume_constructs_result_after_unlock(tmp_path):
    """R6: Resume evaluates max_val == 0 after releasing the mutex, propagating non-lock errors."""
    import contextlib

    (tmp_path / hjs.DRAIN_NAME).write_text('{"draining": true}\n', encoding="utf-8")
    state = {"locked": False, "unlocked": False}

    @contextlib.contextmanager
    def tracking_mutex(path, timeout):
        state["locked"] = True
        try:
            yield
        finally:
            state["locked"] = False
            state["unlocked"] = True

    class FailingMaxSeats(int):
        def __eq__(self, other):
            if other == 0:
                raise PermissionError("simulated comparison error after unlock")
            return super().__eq__(other)

    cfg = hjs.SlotConfig(max_seats=FailingMaxSeats(1))
    with pytest.raises(PermissionError, match="simulated comparison error after unlock"):
        hjs.resume(directory=tmp_path, mutex_fn=tracking_mutex, config=cfg)
    assert state["unlocked"] is True
    assert state["locked"] is False
    assert not (tmp_path / hjs.DRAIN_NAME).exists()


# --------------------------------------------------------------------------- R7


def test_r7_unsupported_platform_scoped_to_platform_boot_and_memory_probes(tmp_path):
    """R7: UnsupportedPlatformError from drain identity_fn or acquire mutex exit must propagate."""
    import contextlib

    # 1. Drain identity_fn raising UnsupportedPlatformError after writing drain marker propagates.
    acq = hjs.acquire(
        "agent-a", "build", directory=tmp_path, pid=os.getpid(),
        now=T0, mem_fn=_mem_gb(32), boot_fn=lambda: BOOT_1,
    )
    assert acq.code == hjs.EXIT_OK

    def failing_identity(_pid):
        raise hjs.UnsupportedPlatformError("identity callback unsupported")

    with pytest.raises(hjs.UnsupportedPlatformError, match="identity callback unsupported"):
        hjs.drain(
            "maint", directory=tmp_path, now=T0,
            identity_fn=failing_identity, boot_fn=lambda: BOOT_1,
        )
    assert (tmp_path / hjs.DRAIN_NAME).exists()

    # 2. Acquire mutex __exit__ raising UnsupportedPlatformError after commit propagates.
    dir_2 = tmp_path / "acq-exit"
    dir_2.mkdir()

    @contextlib.contextmanager
    def bad_exit_mutex(_path, timeout):
        yield
        raise hjs.UnsupportedPlatformError("mutex exit unsupported")

    with pytest.raises(hjs.UnsupportedPlatformError, match="mutex exit unsupported"):
        hjs.acquire(
            "agent-b", "build", directory=dir_2, now=T0,
            mem_fn=_mem_gb(32), boot_fn=lambda: BOOT_1, mutex_fn=bad_exit_mutex,
        )
    assert (dir_2 / hjs.LOCK_NAME).exists()

    # 3. Boot and memory probes raising UnsupportedPlatformError still map to EXIT_USAGE (2).
    dir_3 = tmp_path / "probes"
    dir_3.mkdir()

    def bad_boot():
        raise hjs.UnsupportedPlatformError("boot unsupported")

    def bad_mem():
        raise hjs.UnsupportedPlatformError("mem unsupported")

    assert hjs.drain(directory=dir_3, boot_fn=bad_boot).code == hjs.EXIT_USAGE
    assert hjs.acquire(
        "agent-c", "build", directory=dir_3, now=T0, mem_fn=_mem_gb(32), boot_fn=bad_boot
    ).code == hjs.EXIT_USAGE
    assert hjs.acquire(
        "agent-c", "build", directory=dir_3, now=T0, mem_fn=bad_mem, boot_fn=lambda: BOOT_1
    ).code == hjs.EXIT_USAGE


# --------------------------------------------------------------------------- M4 (core)


def test_m4_core_compatibility_aliases_importable():
    """M4: Direct submodule imports on core must keep working."""
    assert core.MemoryReading is _platform.MemoryReading
    assert core.normalize_memory_reading is _platform.normalize_memory_reading
    assert core.read_memory is _platform.read_memory


# --------------------------------------------------------------------------- M5


def test_m5_validate_seat_record_preserves_error_precedence():
    """M5: Seat validator checks PID/timing, then launching, then consumed waiter fields."""
    base = {
        "agent": "agent-a",
        "job": "build",
        "lease_id": "lease-1",
        "acquired_at": T0.isoformat(),
        "expires_at": T0.isoformat(),
    }
    ok, err = core.validate_seat_record({**base, "pid_started": "invalid", "consumed_waiter_seq": False})
    assert not ok and err == "invalid 'pid_started'"

    ok2, err2 = core.validate_seat_record({**base, "launching": "yes", "consumed_waiter_id": ""})
    assert not ok2 and err2 == "invalid 'launching'"

    ok3, err3 = core.validate_seat_record({**base, "launching": None})
    assert not ok3 and err3 == "invalid 'launching'"


# --------------------------------------------------------------------------- M6


def test_m6_ttl_bounds_keep_distinct_low_and_high_error_messages(tmp_path, monkeypatch):
    """M6: TTL config errors distinguish 'must be positive' from 'must be at most 525600'."""
    cfg_path = tmp_path / hjs.CONFIG_NAME
    for key in ("lock_ttl_minutes", "waiter_ttl_minutes", "launch_timeout_minutes"):
        cfg_path.write_text(json.dumps({key: 0}), encoding="utf-8")
        _cfg, err_low = hjs.load_config(tmp_path)
        assert err_low is not None and f"{key} must be positive" in err_low

        cfg_path.write_text(json.dumps({key: core.MAX_TTL_MINUTES + 1}), encoding="utf-8")
        _cfg, err_high = hjs.load_config(tmp_path)
        assert err_high is not None and f"{key} must be at most {core.MAX_TTL_MINUTES}" in err_high

    cfg_path.unlink()
    monkeypatch.setenv(core.ENV_LOCK_TTL_MINUTES, "0")
    _cfg, env_low = hjs.load_config(tmp_path)
    assert env_low is not None and f"{core.ENV_LOCK_TTL_MINUTES} must be positive" in env_low

    monkeypatch.setenv(core.ENV_LOCK_TTL_MINUTES, str(core.MAX_TTL_MINUTES + 1))
    _cfg, env_high = hjs.load_config(tmp_path)
    assert env_high is not None and f"{core.ENV_LOCK_TTL_MINUTES} must be at most {core.MAX_TTL_MINUTES}" in env_high


# --------------------------------------------------------------------------- M7


def test_m7_repair_queue_samples_clock_before_first_read(tmp_path, monkeypatch):
    """M7: Backup timestamp is sampled immediately after locking, before reading the queue."""
    from datetime import timedelta

    waiters_path = tmp_path / hjs.WAITERS_NAME
    waiters_path.write_bytes(b"corrupt")
    clock = {"now": T0}
    real_read = core.read_bytes_retry

    def advancing_read(path, *args, **kwargs):
        data = real_read(path, *args, **kwargs)
        clock["now"] = T0 + timedelta(seconds=5)
        return data

    monkeypatch.setattr(core, "_now", lambda explicit: explicit or clock["now"])
    monkeypatch.setattr(core, "read_bytes_retry", advancing_read)

    res = hjs.repair_queue(directory=tmp_path)
    assert res.code == hjs.EXIT_OK
    expected_stamp = T0.strftime("%Y%m%dT%H%M%SZ")
    assert f"corrupt-{expected_stamp}.bak" in res.message
    assert (tmp_path / f"{hjs.WAITERS_NAME}.corrupt-{expected_stamp}.bak").exists()


# --------------------------------------------------------------------------- M8


def test_m8_status_dict_key_order_matches_baseline(tmp_path):
    """M8: Normal and unknown status() dicts preserve baseline key insertion order."""
    import contextlib

    expected_keys = [
        "state", "why", "snapshot_consistent", "exit_code", "waiters", "holder", "age_minutes",
        "free_gb", "total_gb", "free_bytes", "total_bytes",
        "commit_free_gb", "commit_total_gb", "commit_free_bytes", "commit_total_bytes",
        "cgroup_free_bytes", "cgroup_limit_bytes",
        "seats", "seats_in_use", "max_holders", "max_why", "max_file",
        "first_seat_min_free_gb", "second_seat_min_free_gb",
        "draining", "drain_reason", "drain_since", "drained", "drain_state",
        "waiters_corrupt", "config_error", "memory_error", "admissions_blocked", "warnings",
    ]

    snap = hjs.status(directory=tmp_path, now=T0, mem_fn=_mem_gb(32), boot_fn=lambda: BOOT_1)
    assert list(snap.keys()) == expected_keys

    @contextlib.contextmanager
    def timeout_mutex(_path, timeout):
        raise TimeoutError("busy")
        yield  # pragma: no cover

    unknown = hjs.status(
        directory=tmp_path, now=T0, mem_fn=_mem_gb(32),
        boot_fn=lambda: BOOT_1, mutex_fn=timeout_mutex,
    )
    assert list(unknown.keys()) == expected_keys


# --------------------------------------------------------------------------- R8


def test_r8_nan_monotonic_clock_keeps_existing_waiter_fifo(tmp_path):
    """R8: NaN mono_now must not drop a waiter with a finite saved monotonic timestamp."""
    waiters_doc = {
        "version": 2,
        "next_seq": 2,
        "boot_id": BOOT_1.boot_id,
        "waiters": {
            "agent-a": {
                "agent": "agent-a",
                "job": "e2e",
                "seq": 1,
                "waiter_id": "w-1",
                "since": T0.isoformat(),
                "last_seen": T0.isoformat(),
                "last_seen_mono": 100.0,
            }
        },
    }
    (tmp_path / hjs.WAITERS_NAME).write_text(json.dumps(waiters_doc), encoding="utf-8")

    res = hjs.acquire(
        "agent-b",
        "build",
        directory=tmp_path,
        now=T0,
        mono_fn=lambda: float("nan"),
        mem_fn=_mem_gb(32),
        boot_fn=lambda: BOOT_1,
        config=hjs.SlotConfig(max_seats=1),
    )
    assert res.code == hjs.EXIT_WAIT_BUSY == 75
    assert "agent-a" in res.message
    assert not (tmp_path / hjs.LOCK_NAME).exists()


# --------------------------------------------------------------------------- R9


def test_r9_low_memory_persists_waiter_before_formatting_message(tmp_path, monkeypatch):
    """R9: Low-memory branch saves the waiter before formatting floor GiB (10**400 probe)."""
    huge_cfg = hjs.SlotConfig(first_seat_min_free_bytes=10**400)
    real_write = core.write_json_atomic

    def deny_waiter_save(path, doc):
        if Path(path).name == hjs.WAITERS_NAME:
            raise PermissionError("simulated waiter save denial")
        return real_write(path, doc)

    monkeypatch.setattr(core, "write_json_atomic", deny_waiter_save)
    res = hjs.acquire(
        "agent-a", "build", directory=tmp_path, now=T0,
        mem_fn=_mem_gb(32), boot_fn=lambda: BOOT_1, config=huge_cfg,
    )
    assert res.code == hjs.EXIT_CANNOT_CHECK == 77

    # With a working save, waiter place is persisted before OverflowError from GiB formatting.
    monkeypatch.setattr(core, "write_json_atomic", real_write)
    with pytest.raises(OverflowError):
        hjs.acquire(
            "agent-a", "build", directory=tmp_path, now=T0,
            mem_fn=_mem_gb(32), boot_fn=lambda: BOOT_1, config=huge_cfg,
        )
    saved = json.loads((tmp_path / hjs.WAITERS_NAME).read_text(encoding="utf-8"))
    assert "agent-a" in saved["waiters"]

    # Second-seat low-memory branch also saves waiter before formatting floor GiB.
    dir_2 = tmp_path / "seat2"
    dir_2.mkdir()
    holder = hjs.acquire(
        "agent-h", "build", directory=dir_2, now=T0,
        mem_fn=_mem_gb(32), boot_fn=lambda: BOOT_1,
    )
    assert holder.code == hjs.EXIT_OK
    monkeypatch.setattr(core, "write_json_atomic", deny_waiter_save)
    res2 = hjs.acquire(
        "agent-b", "e2e", directory=dir_2, now=T0,
        mem_fn=_mem_gb(32), boot_fn=lambda: BOOT_1,
        config=hjs.SlotConfig(second_seat_min_free_bytes=10**400),
    )
    assert res2.code == hjs.EXIT_CANNOT_CHECK == 77


# --------------------------------------------------------------------------- R11


def test_r11_slot_state_defers_launch_timeout_and_recovery_command(tmp_path, monkeypatch):
    """R11: Live unattached wrapper skips launch timeout math and recovery command formatting."""
    from datetime import timedelta

    legacy_record = {
        "version": 2,
        "lease_id": "lease-live-1",
        "agent": "agent-a",
        "job": "build",
        "pid": 4242,
        "pid_started": 100.0,
        "child_pid": None,
        "launching": True,
        "boot_id": BOOT_1.boot_id,
        "acquired_at": T0.isoformat(),
        "expires_at": (T0 + timedelta(minutes=90)).isoformat(),
    }
    fmt_calls: list[tuple] = []
    real_fmt = core.format_cli_command

    def tracked_fmt(*args, **kwargs):
        fmt_calls.append((args, kwargs))
        return real_fmt(*args, **kwargs)

    monkeypatch.setattr(core, "format_cli_command", tracked_fmt)

    live_id = lambda _pid: hjs.ProcInfo(state="alive", started=100.0, detail="alive")
    ev = hjs.slot_state(
        legacy_record,
        T0,
        identity_fn=live_id,
        boot=BOOT_1,
        launch_timeout_minutes=10**10,
        folder=tmp_path,
    )
    assert ev.state == "held"
    assert ev.warning is None
    assert fmt_calls == []

    # Unknown wrapper before launch timeout also does not format recovery command.
    unknown_id = lambda _pid: hjs.ProcInfo(state="unknown", detail="access denied")
    ev_unk = hjs.slot_state(
        legacy_record,
        T0 + timedelta(minutes=1),
        identity_fn=unknown_id,
        boot=BOOT_1,
        launch_timeout_minutes=5,
        folder=tmp_path,
    )
    assert ev_unk.state == "held"
    assert fmt_calls == []


# --------------------------------------------------------------------------- R10


def test_r10_run_captures_attach_pid_before_retry_loop(tmp_path, monkeypatch):
    """R10: Changing child.pid after a failed attach must still retry with the initial PID."""
    attached_pids: list[int] = []
    state = {"pid": 42}

    class ShiftingPidChild:
        @property
        def pid(self) -> int:
            return state["pid"]

        def wait(self) -> int:
            return 0

    def fake_attach(lease_id, child_pid, child_info, *, directory=None, mutex_fn=None):
        attached_pids.append(child_pid)
        if len(attached_pids) == 1:
            state["pid"] = 43
            return False
        return True

    monkeypatch.setattr(cli, "attach_child", fake_attach)
    monkeypatch.setattr(cli.time, "sleep", lambda _sec: None)

    rc = cli.run(
        "agent-a",
        "build",
        ["fake-cmd"],
        directory=tmp_path,
        now=T0,
        mem_fn=_mem_gb(32),
        boot_fn=lambda: BOOT_1,
        identity_fn=lambda _pid: hjs.ProcInfo(state="alive", started=100.0),
        popen_fn=lambda _argv, **_kw: ShiftingPidChild(),
    )
    assert rc == 0
    assert attached_pids == [42, 42]


# --------------------------------------------------------------------------- M1


def test_m1_posix_identity_parses_start_ticks_before_boot_id(tmp_path):
    """M1: Truncated /proc/<pid>/stat reports IndexError before invalid UTF-8 boot_id."""
    (tmp_path / "self").mkdir()
    (tmp_path / "self" / "stat").write_text("1 (self) S 0 1", encoding="utf-8")
    (tmp_path / "1234").mkdir()
    (tmp_path / "1234" / "stat").write_text("1234 (job) R 1 2", encoding="utf-8")
    boot_path = tmp_path / "sys" / "kernel" / "random" / "boot_id"
    boot_path.parent.mkdir(parents=True)
    boot_path.write_bytes(b"\xff\xfe\xfd")

    info = _platform._identity_posix(1234, proc_root=tmp_path)
    assert info.state == "alive"
    assert info.detail == "start time unreadable: list index out of range"


# --------------------------------------------------------------------------- M2


def test_m2_cli_help_strings_and_option_order_match_baseline():
    """M2: CLI help text and option registration order match baseline 3bd0ce4."""
    def _flat(text: str) -> str:
        return " ".join(text.split())

    parser = cli.build_parser()
    top_help = _flat(parser.format_help())
    assert "back up a damaged waiter queue file and reset to an empty queue" in top_help

    subparsers_action = next(
        act for act in parser._actions if isinstance(act, cli.argparse._SubParsersAction)
    )
    choices = subparsers_action.choices

    acq_help = _flat(choices["acquire"].format_help())
    assert "process holding the seat (recommended)" in acq_help
    assert acq_help.index("--pid") < acq_help.index("--json")

    rel_help = _flat(choices["release"].format_help())
    assert rel_help.count("lease ID from acquire") == 2

    run_help = _flat(choices["run"].format_help())
    assert "opt-in; disables /dev/tty inheritance" in run_help

    drain_help = _flat(choices["drain"].format_help())
    assert drain_help.index("--reason") < drain_help.index("--json")


# --------------------------------------------------------------------------- M3


def test_m3_run_rebuilds_recovery_command_on_failed_release(tmp_path, monkeypatch, capsys):
    """M3: Failed release after normal exit or failed spawn resolves updated directory target."""
    link_dir = tmp_path / "slot-link"
    target_a = tmp_path / "target-a"
    target_b = tmp_path / "target-b"
    link_dir.mkdir()
    target_a.mkdir()
    target_b.mkdir()

    # 1. Normal child exit followed by failed release after retargeting.
    current_target = {"path": target_a}
    real_resolve = Path.resolve

    def retargeted_resolve(self, *args, **kwargs):
        if self == link_dir:
            return current_target["path"]
        return real_resolve(self, *args, **kwargs)

    class DummyChild:
        pid = 555

        def wait(self) -> int:
            current_target["path"] = target_b
            return 0

    monkeypatch.setattr(Path, "resolve", retargeted_resolve)
    monkeypatch.setattr(cli, "attach_child", lambda *_a, **_kw: True)
    monkeypatch.setattr(
        cli, "release", lambda *_a, **_kw: hjs.ActionResult(hjs.EXIT_CANNOT_CHECK, "release failed")
    )

    rc = cli.run(
        "agent-a",
        "build",
        ["fake-cmd"],
        directory=link_dir,
        now=T0,
        mem_fn=_mem_gb(32),
        boot_fn=lambda: BOOT_1,
        identity_fn=lambda _pid: hjs.ProcInfo(state="alive", started=100.0),
        popen_fn=lambda _argv, **_kw: DummyChild(),
    )
    assert rc == 0
    err_lines = [line for line in capsys.readouterr().err.splitlines() if "Could not release" in line]
    assert len(err_lines) == 1
    assert str(target_b) in err_lines[0]
    assert str(target_a) not in err_lines[0]

    # 2. Failed spawn followed by failed release after retargeting.
    dir_2 = tmp_path / "slot-link-2"
    dir_2.mkdir()
    target_c = tmp_path / "target-c"
    target_d = tmp_path / "target-d"
    target_c.mkdir()
    target_d.mkdir()
    current_target2 = {"path": target_c}

    def retargeted_resolve2(self, *args, **kwargs):
        if self == dir_2:
            return current_target2["path"]
        return real_resolve(self, *args, **kwargs)

    def failing_popen(_argv, **_kw):
        current_target2["path"] = target_d
        raise FileNotFoundError("no such binary")

    monkeypatch.setattr(Path, "resolve", retargeted_resolve2)
    rc2 = cli.run(
        "agent-b",
        "build",
        ["missing-cmd"],
        directory=dir_2,
        now=T0,
        mem_fn=_mem_gb(32),
        boot_fn=lambda: BOOT_1,
        identity_fn=lambda _pid: hjs.ProcInfo(state="alive", started=100.0),
        popen_fn=failing_popen,
    )
    assert rc2 == hjs.EXIT_USAGE
    err_lines2 = [
        line for line in capsys.readouterr().err.splitlines() if "Could not start the job" in line
    ]
    assert len(err_lines2) == 1
    assert str(target_d) in err_lines2[0]
    assert str(target_c) not in err_lines2[0]


# --------------------------------------------------------------------------- M4 (cli)


def test_m4_cli_host_boot_alias_importable():
    """M4: Direct submodule import cli.HostBoot must keep working."""
    assert cli.HostBoot is _platform.HostBoot
