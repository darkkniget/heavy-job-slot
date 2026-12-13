"""Regression tests for Slim Round 3 review findings (N1-N4)."""

from __future__ import annotations

import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

import heavy_job_slot as hjs
from heavy_job_slot import _state, core

T0 = datetime(2026, 6, 1, 12, 0, 0, tzinfo=timezone.utc)
BOOT_1 = hjs.HostBoot(platform="windows", boot_id="boot-r3-1")


def _mem_gb(free_gb: float, total_gb: float = 64.0):
    def _reader():
        return hjs.MemoryReading(
            avail_bytes=int(free_gb * hjs.GIB),
            total_bytes=int(total_gb * hjs.GIB),
        )

    return _reader


# --------------------------------------------------------------------------- N1


def test_n1_flock_attribute_lookup_oserror_retries_as_busy_and_unlock_propagates(
    tmp_path, monkeypatch
):
    """N1: OSError looking up LK_NBLCK during acquire returns 75; unlock OSError still raises."""

    class _FaultyMsvcrt:
        @property
        def LK_NBLCK(self):
            raise OSError("simulated LK_NBLCK attribute lookup failure")

        @property
        def LK_UNLCK(self):
            raise OSError("simulated LK_UNLCK attribute lookup failure")

        def locking(self, fd, mode, nbytes):
            raise AssertionError("locking() should not be reached when flag lookup raises")

    monkeypatch.setattr(_state.os, "name", "nt")
    monkeypatch.setitem(sys.modules, "msvcrt", _FaultyMsvcrt())

    res = hjs.acquire(
        "agent-a",
        "build",
        directory=tmp_path,
        now=T0,
        mem_fn=_mem_gb(32),
        boot_fn=lambda: BOOT_1,
        mutex_fn=lambda path, timeout: _state.file_mutex(path, timeout=0.0),
    )
    assert res.code == hjs.EXIT_WAIT_BUSY == 75

    # Unlock errors must still propagate (preserving R2).
    lock_file = tmp_path / "unlock-probe.lock"
    fd = os.open(str(lock_file), os.O_RDWR | os.O_CREAT, 0o600)
    try:
        with pytest.raises(OSError, match="LK_UNLCK"):
            _state._flock(fd, lock=False)
    finally:
        os.close(fd)


# --------------------------------------------------------------------------- N2


def test_n2_repair_queue_honors_falsy_sync_dir_callable_before_unlink(tmp_path, monkeypatch):
    """N2: A false-valued sync callable must still run on backup and block queue unlink."""
    waiters_path = tmp_path / hjs.WAITERS_NAME
    damaged = b'{"version": 2, "waiters": [broken'
    waiters_path.write_bytes(damaged)

    events: list[str] = []
    real_replace = os.replace
    real_unlink = core.unlink_retry

    class _FalsyFailingSync:
        def __bool__(self) -> bool:
            return False

        def __call__(self, directory: Path) -> None:
            events.append("supplied_sync")
            raise PermissionError("simulated falsy sync denial")

    def tracked_replace(src, dst):
        if ".corrupt-" in Path(dst).name:
            events.append("backup_replace")
        return real_replace(src, dst)

    def tracked_fallback_sync(directory):
        events.append("fallback_sync")

    def tracked_unlink(path, *args, **kwargs):
        if Path(path) == waiters_path:
            events.append("unlink_queue")
        return real_unlink(path, *args, **kwargs)

    monkeypatch.setattr(_state.os, "replace", tracked_replace)
    monkeypatch.setattr(_state, "_fsync_parent_dir", tracked_fallback_sync)
    monkeypatch.setattr(core, "_fsync_parent_dir", _FalsyFailingSync())
    monkeypatch.setattr(core, "unlink_retry", tracked_unlink)

    res = hjs.repair_queue(directory=tmp_path, now=T0)
    assert res.code == hjs.EXIT_CANNOT_CHECK == 77
    assert events == ["backup_replace", "supplied_sync"]
    assert waiters_path.read_bytes() == damaged


# --------------------------------------------------------------------------- N3


def test_n3_drain_resolves_dir_before_platform_check_while_resume_and_repair_keep_platform_first(
    tmp_path, monkeypatch
):
    """N3: drain() resolves folder once before platform check; resume/repair stay platform-first."""
    real_platform = sys.platform
    monkeypatch.delenv(hjs.ENV_DIR, raising=False)
    monkeypatch.delenv("XDG_STATE_HOME", raising=False)
    monkeypatch.delenv("LOCALAPPDATA", raising=False)
    monkeypatch.setattr(sys, "platform", "darwin")

    def broken_home():
        raise RuntimeError("simulated home lookup failure")

    monkeypatch.setattr(Path, "home", staticmethod(broken_home))

    with pytest.raises(RuntimeError, match="simulated home lookup failure"):
        hjs.drain()

    assert hjs.resume().code == hjs.EXIT_USAGE == 2
    assert hjs.repair_queue().code == hjs.EXIT_USAGE == 2

    # Confirm drain() resolves its directory exactly once when successful.
    monkeypatch.setattr(sys, "platform", real_platform)
    resolve_calls: list[object] = []
    real_resolve = core.resolve_dir

    def tracked_resolve(directory):
        resolve_calls.append(directory)
        return real_resolve(directory)

    monkeypatch.setattr(core, "resolve_dir", tracked_resolve)
    ok_res = hjs.drain("maintenance", directory=tmp_path, now=T0, boot_fn=lambda: BOOT_1)
    assert ok_res.code == hjs.EXIT_OK
    assert resolve_calls == [tmp_path]


# --------------------------------------------------------------------------- N4


def test_n4_first_seat_low_memory_computes_floor_before_below_gib_display(tmp_path):
    """N4: First-seat low-memory formatter computes floor GiB before calling _fmt_below_gib."""

    class _StatefulThreshold(int):
        def __new__(cls, value: int):
            obj = super().__new__(cls, value)
            obj._divisions = 0
            return obj

        def __truediv__(self, other):
            self._divisions += 1
            return 1.0 if self._divisions == 1 else 2.0

    cfg = hjs.SlotConfig(first_seat_min_free_bytes=_StatefulThreshold(hjs.GIB))
    res = hjs.acquire(
        "agent-a",
        "build",
        directory=tmp_path,
        now=T0,
        mem_fn=_mem_gb(0, 64),
        boot_fn=lambda: BOOT_1,
        config=cfg,
    )
    assert res.code == hjs.EXIT_WAIT_MEMORY == 76
    assert "A heavy job needs 1 GiB." in res.message



