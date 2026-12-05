"""Tests for exact byte floors, mutex-scoped sampling, lease IDs, live-job preservation,
child tracking, reboot staleness, safe drain, crash/I/O safety, and agent name validation."""

from __future__ import annotations

import contextlib
import json
import os
import signal
import subprocess
import threading
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

import heavy_job_slot as hjs
from heavy_job_slot import HostBoot, MemoryReading, ProcInfo
from heavy_job_slot import _state as state_mod
from heavy_job_slot import cli, core

T0 = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)
BOOT_LINUX_1 = HostBoot("linux", boot_id="11111111-1111-1111-1111-111111111111")
BOOT_LINUX_2 = HostBoot("linux", boot_id="22222222-2222-2222-2222-222222222222")
BOOT_WIN_1 = HostBoot("windows", boot_time=1_700_000_000.0, uptime_seconds=3600.0)
BOOT_WIN_REBOOTED = HostBoot("windows", boot_time=1_700_003_700.0, uptime_seconds=45.0)


@pytest.fixture(autouse=True)
def isolated_default_dir(monkeypatch, tmp_path):
    monkeypatch.setenv(hjs.ENV_DIR, str(tmp_path / "isolated-default"))


def mem_bytes(avail: int, total: int = 64 * hjs.GIB):
    return lambda: MemoryReading(avail, total)


def ident_map(mapping: dict[int, ProcInfo]):
    def fn(pid):
        return mapping.get(int(pid), ProcInfo("unknown", detail="unlisted"))

    return fn


def _m(minutes: float) -> datetime:
    return T0 + timedelta(minutes=minutes)


# --------------------------------------------------------------------------- Must-fix #1: exact bytes & mutex-scoped read


def test_exact_floor_bytes_first_seat(tmp_path):
    below = hjs.acquire(
        "agent-a",
        "build",
        directory=tmp_path,
        now=T0,
        mem_fn=mem_bytes(8 * hjs.GIB - 1),
        boot_fn=lambda: BOOT_LINUX_1,
    )
    assert below.code == hjs.EXIT_WAIT_MEMORY == 76
    assert str(8 * hjs.GIB - 1) in below.message
    assert not (tmp_path / hjs.LOCK_NAME).exists()

    exact = hjs.acquire(
        "agent-a",
        "build",
        directory=tmp_path,
        now=_m(1),
        mem_fn=mem_bytes(8 * hjs.GIB),
        boot_fn=lambda: BOOT_LINUX_1,
    )
    assert exact.code == 0, exact.message
    assert exact.seat == 1


def test_exact_floor_bytes_second_seat(tmp_path):
    r1 = hjs.acquire(
        "agent-a",
        "build",
        directory=tmp_path,
        now=T0,
        mem_fn=mem_bytes(32 * hjs.GIB),
        boot_fn=lambda: BOOT_LINUX_1,
    )
    assert r1.code == 0

    below = hjs.acquire(
        "agent-b",
        "e2e",
        directory=tmp_path,
        now=_m(1),
        mem_fn=mem_bytes(20 * hjs.GIB - 1),
        boot_fn=lambda: BOOT_LINUX_1,
    )
    assert below.code == hjs.EXIT_WAIT_BUSY == 75
    assert str(20 * hjs.GIB - 1) in below.message
    assert not (tmp_path / hjs.SEAT2_NAME).exists()

    exact = hjs.acquire(
        "agent-b",
        "e2e",
        directory=tmp_path,
        now=_m(2),
        mem_fn=mem_bytes(20 * hjs.GIB),
        boot_fn=lambda: BOOT_LINUX_1,
    )
    assert exact.code == 0, exact.message
    assert exact.seat == 2


def test_memory_is_sampled_inside_mutex_not_before(tmp_path):
    """Simulate memory dropping while waiting on the mutex; acquire must see the post-lock value."""
    events: list[str] = []
    avail = {"bytes": 30 * hjs.GIB}

    @contextlib.contextmanager
    def tracking_mutex(path, timeout):
        events.append("mutex_wait")
        # Another job took seat 1 and drove available RAM down to 12 GiB while we waited.
        with state_mod.file_mutex(path, timeout):
            events.append("mutex_enter")
            avail["bytes"] = 12 * hjs.GIB
            yield
            events.append("mutex_exit")

    # Seed seat 1 held by agent-a.
    r1 = hjs.acquire(
        "agent-a",
        "build",
        directory=tmp_path,
        now=T0,
        mem_fn=mem_bytes(30 * hjs.GIB),
        boot_fn=lambda: BOOT_LINUX_1,
    )
    assert r1.code == 0

    def tracked_mem():
        events.append("mem_read")
        return MemoryReading(avail["bytes"], 64 * hjs.GIB)

    res = hjs.acquire(
        "agent-b",
        "e2e",
        directory=tmp_path,
        now=_m(1),
        mem_fn=tracked_mem,
        mutex_fn=tracking_mutex,
        boot_fn=lambda: BOOT_LINUX_1,
    )
    assert res.code == 75
    assert events.index("mutex_enter") < events.index("mem_read") < events.index("mutex_exit")
    assert not (tmp_path / hjs.SEAT2_NAME).exists()


# --------------------------------------------------------------------------- Must-fix #2: lease IDs


def test_delayed_repeated_and_wrong_lease_id_release(tmp_path):
    r1 = hjs.acquire("agent-a", "job-1", directory=tmp_path, now=T0, mem_fn=mem_bytes(30 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1)
    assert r1.code == 0 and r1.lease_id

    # Wrong lease ID for active holder does nothing.
    wrong = hjs.release("agent-a", "wrong-lease-id", directory=tmp_path)
    assert wrong.code == hjs.EXIT_NOT_HOLDER == 1
    assert (tmp_path / hjs.LOCK_NAME).exists()

    # Release lease 1 properly, then re-acquire lease 2 for the same agent.
    assert hjs.release("agent-a", r1.lease_id, directory=tmp_path).code == 0
    r2 = hjs.acquire("agent-a", "job-2", directory=tmp_path, now=_m(1), mem_fn=mem_bytes(30 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1)
    assert r2.code == 0 and r2.lease_id and r2.lease_id != r1.lease_id

    # Delayed / repeated release with old lease ID MUST NOT delete lease 2!
    delayed = hjs.release("agent-a", r1.lease_id, directory=tmp_path)
    assert delayed.code == hjs.EXIT_NOT_HOLDER == 1
    assert json.loads((tmp_path / hjs.LOCK_NAME).read_text(encoding="utf-8"))["lease_id"] == r2.lease_id

    # Valid release with lease 2 succeeds; repeated release when completely free is idempotent OK.
    assert hjs.release("agent-a", r2.lease_id, directory=tmp_path).code == 0
    assert hjs.release("agent-a", r2.lease_id, directory=tmp_path).code == 0


def test_release_without_matching_lease_cannot_erase_damaged_seat(tmp_path):
    (tmp_path / hjs.LOCK_NAME).write_text("{corrupt", encoding="utf-8")
    res = hjs.release("agent-a", "no-such-lease", directory=tmp_path)
    assert res.code == hjs.EXIT_NOT_HOLDER == 1
    assert (tmp_path / hjs.LOCK_NAME).read_text(encoding="utf-8") == "{corrupt"


def test_release_clears_only_own_seat_when_other_seat_is_corrupt(tmp_path):
    (tmp_path / hjs.LOCK_NAME).write_text("{corrupt", encoding="utf-8")
    doc2 = {
        "version": 2,
        "lease_id": "lease-seat-2",
        "agent": "agent-b",
        "job": "deploy",
        "pid": None,
        "acquired_at": T0.isoformat(),
        "expires_at": _m(90).isoformat(),
    }
    (tmp_path / hjs.SEAT2_NAME).write_text(json.dumps(doc2), encoding="utf-8")
    res = hjs.release("agent-b", "lease-seat-2", directory=tmp_path)
    assert res.code == 0
    assert "Seat 1 is unreadable" in res.message
    assert not (tmp_path / hjs.SEAT2_NAME).exists()
    assert (tmp_path / hjs.LOCK_NAME).exists()


def test_cli_release_requires_lease_id(tmp_path, capsys):
    assert hjs.main(["release", "--dir", str(tmp_path), "agent-a"]) == hjs.EXIT_USAGE == 2
    assert "Lease ID is required" in capsys.readouterr().err


# --------------------------------------------------------------------------- Must-fix #3: no takeover of live job past 90m


@pytest.mark.parametrize("state", ["alive", "unknown"])
def test_live_or_unknown_process_backed_job_past_90_minutes_keeps_seat_and_warns(tmp_path, state):
    pid_info = ProcInfo(state, started=1000.0 if state == "alive" else None, detail="test")
    r1 = hjs.acquire(
        "agent-a",
        "long-build",
        directory=tmp_path,
        pid=4242,
        pid_started=1000.0,
        now=T0,
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({4242: pid_info}),
        boot_fn=lambda: BOOT_LINUX_1,
    )
    assert r1.code == 0

    # Force single-seat mode so a takeover attempt directly contests Seat 1 at T0 + 120 minutes.
    (tmp_path / hjs.MAX_NAME).write_text("1", encoding="utf-8")
    later = _m(120)
    res = hjs.acquire(
        "agent-b",
        "e2e",
        directory=tmp_path,
        now=later,
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({4242: pid_info}),
        boot_fn=lambda: BOOT_LINUX_1,
    )
    assert res.code == hjs.EXIT_WAIT_BUSY == 75
    assert json.loads((tmp_path / hjs.LOCK_NAME).read_text(encoding="utf-8"))["agent"] == "agent-a"

    info = hjs.status(
        directory=tmp_path,
        now=later,
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({4242: pid_info}),
        boot_fn=lambda: BOOT_LINUX_1,
    )
    assert info["seats"][0]["state"] == "held"
    assert info["seats"][0]["warning"] is not None
    assert any("90-minute" in w for w in info["warnings"])
    assert "WARNING:" in hjs.format_status(info)


# --------------------------------------------------------------------------- Must-fix #4: wrapper dies / child lives & Popen safety


def test_wrapper_dies_while_child_lives_keeps_seat_held(tmp_path):
    r1 = hjs.acquire(
        "agent-a",
        "browser-suite",
        directory=tmp_path,
        pid=1001,
        pid_started=1000.0,
        launching=True,
        now=T0,
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({1001: ProcInfo("alive", 1000.0)}),
        boot_fn=lambda: BOOT_LINUX_1,
    )
    assert r1.code == 0 and r1.lease_id
    assert core.attach_child(r1.lease_id, 2002, ProcInfo("alive", 1005.0), directory=tmp_path)
    (tmp_path / hjs.MAX_NAME).write_text("1", encoding="utf-8")

    # Wrapper (1001) is gone, child (2002) is alive -> seat MUST stay held.
    res = hjs.acquire(
        "agent-b",
        "deploy",
        directory=tmp_path,
        now=_m(5),
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({1001: ProcInfo("gone"), 2002: ProcInfo("alive", 1005.0)}),
        boot_fn=lambda: BOOT_LINUX_1,
    )
    assert res.code == 75
    assert json.loads((tmp_path / hjs.LOCK_NAME).read_text(encoding="utf-8"))["agent"] == "agent-a"

    # Wrapper gone, child unknown -> seat STILL stays held.
    res_unk = hjs.acquire(
        "agent-b",
        "deploy",
        directory=tmp_path,
        now=_m(6),
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({1001: ProcInfo("gone"), 2002: ProcInfo("unknown")}),
        boot_fn=lambda: BOOT_LINUX_1,
    )
    assert res_unk.code == 75

    # Both wrapper and child positively gone -> seat becomes stale and can be taken over.
    res_gone = hjs.acquire(
        "agent-b",
        "deploy",
        directory=tmp_path,
        now=_m(7),
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({1001: ProcInfo("gone"), 2002: ProcInfo("gone")}),
        boot_fn=lambda: BOOT_LINUX_1,
    )
    assert res_gone.code == 0
    assert json.loads((tmp_path / hjs.LOCK_NAME).read_text(encoding="utf-8"))["agent"] == "agent-b"


def test_launching_crash_before_child_attached_keeps_seat_reserved(tmp_path):
    r1 = hjs.acquire(
        "agent-a",
        "build",
        directory=tmp_path,
        pid=1001,
        pid_started=1000.0,
        launching=True,
        now=T0,
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({1001: ProcInfo("alive", 1000.0)}),
        boot_fn=lambda: BOOT_LINUX_1,
    )
    assert r1.code == 0
    (tmp_path / hjs.MAX_NAME).write_text("1", encoding="utf-8")

    # Wrapper died before attach_child -> ambiguous startup state stays reserved on same boot.
    res = hjs.acquire(
        "agent-b",
        "deploy",
        directory=tmp_path,
        now=_m(5),
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({1001: ProcInfo("gone")}),
        boot_fn=lambda: BOOT_LINUX_1,
    )
    assert res.code == 75

    # After a host reboot, even an ambiguous launching record is positively stale.
    res_reboot = hjs.acquire(
        "agent-b",
        "deploy",
        directory=tmp_path,
        now=_m(6),
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({1001: ProcInfo("gone")}),
        boot_fn=lambda: BOOT_LINUX_2,
    )
    assert res_reboot.code == 0


@pytest.mark.parametrize(
    ("commit_boot", "read_boot"),
    [
        (
            HostBoot("windows", boot_id=None, uptime_seconds=None),
            HostBoot("windows", boot_id="win-boot-9", uptime_seconds=600.0),
        ),
        (
            HostBoot("windows", boot_id="win-boot-9", uptime_seconds=100.0),
            HostBoot("windows", boot_id=None, uptime_seconds=None),
        ),
        (
            HostBoot("windows", boot_id=None, uptime_seconds=100.0),
            HostBoot("windows", boot_id=None, uptime_seconds=500.0),
        ),
    ],
    ids=[
        "no-boot-evidence-at-commit",
        "no-boot-evidence-at-read",
        "missing-boot-id-higher-later-uptime",
    ],
)
def test_launch_reservation_without_reliable_boot_evidence_stays_held_and_warns_past_timeout(
    tmp_path, commit_boot, read_boot
):
    """An orphaned launch reservation never frees on timeout alone (even without boot_id evidence);
    it stays held before and after launch_timeout_minutes and warns with the exact lease recovery command."""
    from heavy_job_slot import _state

    (tmp_path / hjs.MAX_NAME).write_text("1", encoding="utf-8")
    r1 = hjs.acquire(
        "agent-a",
        "build",
        directory=tmp_path,
        pid=1001,
        pid_started=1000.0,
        launching=True,
        now=T0,
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({1001: ProcInfo("alive", 1000.0)}),
        boot_fn=lambda: commit_boot,
    )
    assert r1.code == 0 and r1.lease_id
    if commit_boot.boot_id is None:
        assert r1.warning is not None and "boot" in r1.warning.lower()
    expected_cmd = _state.format_cli_command("release", "agent-a", r1.lease_id, folder=tmp_path)

    # Wrapper exits before attach_child; within default launch timeout (at +2 min) seat stays held.
    during = hjs.acquire(
        "agent-b",
        "deploy",
        directory=tmp_path,
        now=_m(2),
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({1001: ProcInfo("gone")}),
        boot_fn=lambda: read_boot,
    )
    assert during.code == hjs.EXIT_WAIT_BUSY == 75
    assert expected_cmd in during.message

    st_during = hjs.status(
        directory=tmp_path,
        now=_m(2),
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({1001: ProcInfo("gone")}),
        boot_fn=lambda: read_boot,
    )
    assert st_during["seats"][0]["state"] == "held"
    assert any(expected_cmd in w for w in st_during["warnings"])
    assert not any("exceeded" in w.lower() for w in st_during["warnings"])

    # After default launch timeout (+6 min > 5 min): seat STILL stays held (never auto-freed on timeout),
    # and status + blocked acquire escalate the warning with the exact recovery command.
    st_after = hjs.status(
        directory=tmp_path,
        now=_m(6),
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({1001: ProcInfo("gone")}),
        boot_fn=lambda: read_boot,
    )
    assert st_after["seats"][0]["state"] == "held"
    assert any("5-minute" in w and expected_cmd in w for w in st_after["warnings"])

    after = hjs.acquire(
        "agent-b",
        "deploy",
        directory=tmp_path,
        now=_m(6),
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({1001: ProcInfo("gone")}),
        boot_fn=lambda: read_boot,
    )
    assert after.code == hjs.EXIT_WAIT_BUSY == 75
    assert "5-minute" in after.message and expected_cmd in after.message


def test_launch_timeout_is_configurable_via_env_and_config(tmp_path, monkeypatch):
    """Custom launch_timeout_minutes controls when an orphaned launch reservation escalates its warning
    while keeping the seat held."""
    from heavy_job_slot import _state

    (tmp_path / hjs.MAX_NAME).write_text("1", encoding="utf-8")
    no_boot = HostBoot("windows", boot_id=None, uptime_seconds=None)
    r1 = hjs.acquire(
        "agent-a",
        "build",
        directory=tmp_path,
        pid=1001,
        pid_started=1000.0,
        launching=True,
        now=T0,
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({1001: ProcInfo("alive", 1000.0)}),
        boot_fn=lambda: no_boot,
    )
    assert r1.code == 0 and r1.lease_id
    expected_cmd = _state.format_cli_command("release", "agent-a", r1.lease_id, folder=tmp_path)

    monkeypatch.setenv("HEAVY_SLOT_LAUNCH_TIMEOUT_MINUTES", "2")
    # Held before (+1 min) and after (+3 min) the 2-minute threshold; warning escalates past 2 minutes.
    before = hjs.acquire(
        "agent-b",
        "deploy",
        directory=tmp_path,
        now=_m(1),
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({1001: ProcInfo("gone")}),
        boot_fn=lambda: no_boot,
    )
    assert before.code == 75
    assert "2-minute" not in before.message

    past = hjs.acquire(
        "agent-b",
        "deploy",
        directory=tmp_path,
        now=_m(3),
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({1001: ProcInfo("gone")}),
        boot_fn=lambda: no_boot,
    )
    assert past.code == 75
    assert "2-minute" in past.message and expected_cmd in past.message



def test_run_interruption_never_kills_child_and_waits_before_releasing(tmp_path):
    """Fake Popen that raises KeyboardInterrupt on first wait() must NEVER be killed or abandoned."""
    events: list[str] = []

    class FakeChild:
        pid = 99999

        def __init__(self):
            self.wait_calls = 0

        def wait(self):
            self.wait_calls += 1
            events.append(f"wait-{self.wait_calls}")
            if self.wait_calls == 1:
                # Seat must still exist during interrupt.
                assert (tmp_path / hjs.LOCK_NAME).exists()
                raise KeyboardInterrupt()
            # Seat must still exist until wait() returns.
            assert (tmp_path / hjs.LOCK_NAME).exists()
            return 0

        def kill(self):  # pragma: no cover
            events.append("kill")
            raise AssertionError("run() must never kill the child")

        def terminate(self):  # pragma: no cover
            events.append("terminate")
            raise AssertionError("run() must never terminate the child")

        def send_signal(self, sig):
            events.append(f"send_signal-{sig}")

    fake = FakeChild()
    code = hjs.run(
        "agent-a",
        "build",
        ["fake-cmd", "--arg"],
        directory=tmp_path,
        now=T0,
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=lambda pid: ProcInfo("alive", 1000.0 + (1.0 if pid == 99999 else 0.0)),
        boot_fn=lambda: BOOT_LINUX_1,
        popen_fn=lambda argv: fake,
    )
    assert code == 0
    assert events == ["wait-1", "wait-2"]
    assert not (tmp_path / hjs.LOCK_NAME).exists()


# --------------------------------------------------------------------------- Must-fix #5: reboot staleness


def test_reboot_staleness_linux_boot_id_invalidates_timer_and_unknown_pid_leases(tmp_path):
    (tmp_path / hjs.MAX_NAME).write_text("1", encoding="utf-8")
    # 1. Timer-only lease (pid=None) acquired before reboot.
    r1 = hjs.acquire(
        "agent-a", "build", directory=tmp_path, now=T0, mem_fn=mem_bytes(30 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1
    )
    assert r1.code == 0
    # After reboot (5 minutes later), seat is positively stale even without PID.
    r2 = hjs.acquire(
        "agent-b", "e2e", directory=tmp_path, now=_m(5), mem_fn=mem_bytes(30 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_2
    )
    assert r2.code == 0
    assert "(the old holder had finished)" in r2.message

    # 2. Process-backed lease whose PID is reused by an inaccessible/unknown process after reboot.
    assert hjs.release("agent-b", r2.lease_id, directory=tmp_path).code == 0
    r3 = hjs.acquire(
        "agent-a",
        "build",
        directory=tmp_path,
        pid=4242,
        pid_start_ticks=5555,
        now=_m(6),
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({4242: ProcInfo("alive", start_ticks=5555, boot_id=BOOT_LINUX_1.boot_id)}),
        boot_fn=lambda: BOOT_LINUX_1,
    )
    assert r3.code == 0
    r4 = hjs.acquire(
        "agent-b",
        "e2e",
        directory=tmp_path,
        now=_m(10),
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({4242: ProcInfo("unknown", detail="access denied")}),
        boot_fn=lambda: BOOT_LINUX_2,
    )
    assert r4.code == 0


def test_reboot_staleness_windows_boot_time_and_uptime(tmp_path):
    (tmp_path / hjs.MAX_NAME).write_text("1", encoding="utf-8")
    r1 = hjs.acquire(
        "agent-a",
        "build",
        directory=tmp_path,
        pid=4242,
        pid_started=1_700_000_500.0,
        now=T0,
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({4242: ProcInfo("alive", 1_700_000_500.0)}),
        boot_fn=lambda: BOOT_WIN_1,
    )
    assert r1.code == 0
    # Same boot: unknown PID stays held.
    still_held = hjs.acquire(
        "agent-b",
        "e2e",
        directory=tmp_path,
        now=_m(5),
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({4242: ProcInfo("unknown")}),
        boot_fn=lambda: BOOT_WIN_1,
    )
    assert still_held.code == 75
    # After Windows reboot (uptime reset + boot_time advanced): positively stale.
    taken = hjs.acquire(
        "agent-b",
        "e2e",
        directory=tmp_path,
        now=_m(6),
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({4242: ProcInfo("unknown")}),
        boot_fn=lambda: BOOT_WIN_REBOOTED,
    )
    assert taken.code == 0


@pytest.mark.parametrize("step_hours", [2, -2], ids=["step-plus-2h", "step-minus-2h"])
@pytest.mark.parametrize("pid_state", ["alive", "unknown"])
def test_windows_clock_step_preserves_live_or_unknown_seat_and_waiters(tmp_path, step_hours, pid_state):
    """A +2h or -2h wall-clock step on the same Windows boot must never free a seat or drop waiters."""
    (tmp_path / hjs.MAX_NAME).write_text("1", encoding="utf-8")
    clock = {"wall": T0, "mono": 1000.0, "uptime": 3600.0}

    def fake_boot() -> HostBoot:
        # Even if a caller supplies a wall-clock-derived boot_time, is_earlier_boot must ignore it.
        return HostBoot(
            "windows",
            boot_id=None,
            boot_time=round(clock["wall"].timestamp() - clock["uptime"], 1),
            uptime_seconds=clock["uptime"],
        )

    pid_info = ProcInfo(pid_state, started=1_700_000_500.0 if pid_state == "alive" else None, detail="test")
    r1 = hjs.acquire(
        "agent-a",
        "long-build",
        directory=tmp_path,
        pid=4242,
        pid_started=1_700_000_500.0,
        now=clock["wall"],
        mono_fn=lambda: clock["mono"],
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({4242: pid_info}),
        boot_fn=fake_boot,
    )
    assert r1.code == 0 and r1.lease_id

    # agent-b joins the FIFO waiter queue before the clock step.
    clock["wall"] = T0 + timedelta(minutes=1)
    clock["mono"] += 60.0
    clock["uptime"] += 60.0
    wait_b = hjs.acquire(
        "agent-b",
        "e2e",
        directory=tmp_path,
        now=clock["wall"],
        mono_fn=lambda: clock["mono"],
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({4242: pid_info}),
        boot_fn=fake_boot,
    )
    assert wait_b.code == 75

    # Step the wall clock by +2h or -2h on the SAME boot (uptime and monotonic advance +60s).
    clock["wall"] = clock["wall"] + timedelta(hours=step_hours, minutes=1)
    clock["mono"] += 60.0
    clock["uptime"] += 60.0

    # Newcomer agent-c must NOT evict agent-a!
    contend = hjs.acquire(
        "agent-c",
        "deploy",
        directory=tmp_path,
        now=clock["wall"],
        mono_fn=lambda: clock["mono"],
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({4242: pid_info}),
        boot_fn=fake_boot,
    )
    assert contend.code == 75
    assert json.loads((tmp_path / hjs.LOCK_NAME).read_text(encoding="utf-8"))["agent"] == "agent-a"

    # Both the held seat and the active waiter queue must survive the clock step.
    st = hjs.status(
        directory=tmp_path,
        now=clock["wall"],
        mono_fn=lambda: clock["mono"],
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({4242: pid_info}),
        boot_fn=fake_boot,
    )
    assert st["seats"][0]["state"] == "held"
    assert [w["agent"] for w in st["waiters"]] == ["agent-b", "agent-c"]

    # After agent-a releases, agent-b is still first in line (never dropped by the clock step).
    assert hjs.release("agent-a", r1.lease_id, directory=tmp_path).code == 0
    assert (
        hjs.acquire(
            "agent-c",
            "deploy",
            directory=tmp_path,
            now=clock["wall"],
            mono_fn=lambda: clock["mono"],
            mem_fn=mem_bytes(30 * hjs.GIB),
            boot_fn=fake_boot,
        ).code
        == 75
    )
    r_b = hjs.acquire(
        "agent-b",
        "e2e",
        directory=tmp_path,
        now=clock["wall"],
        mono_fn=lambda: clock["mono"],
        mem_fn=mem_bytes(30 * hjs.GIB),
        boot_fn=fake_boot,
    )
    assert r_b.code == 0


def test_windows_boot_id_change_detects_reboot_even_with_higher_uptime(tmp_path):
    """Windows boot_id increment positively detects reboot even after the new boot exceeds old uptime."""
    (tmp_path / hjs.MAX_NAME).write_text("1", encoding="utf-8")
    boot1 = HostBoot("windows", boot_id="win-boot-10", uptime_seconds=120.0)
    boot2 = HostBoot("windows", boot_id="win-boot-11", uptime_seconds=900.0)

    r1 = hjs.acquire(
        "agent-a",
        "build",
        directory=tmp_path,
        pid=4242,
        pid_started=1_700_000_500.0,
        now=T0,
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({4242: ProcInfo("alive", 1_700_000_500.0)}),
        boot_fn=lambda: boot1,
    )
    assert r1.code == 0

    r2 = hjs.acquire(
        "agent-b",
        "e2e",
        directory=tmp_path,
        now=_m(20),
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({4242: ProcInfo("unknown")}),
        boot_fn=lambda: boot2,
    )
    assert r2.code == 0
    assert "(the old holder had finished)" in r2.message


@pytest.mark.parametrize("boot_id", ["win-boot-42", None], ids=["with-boot-id", "without-boot-id"])
def test_stale_prelock_uptime_cannot_evict_live_seat_or_falsely_complete_drain(tmp_path, boot_id):
    """Boot/uptime and monotonic samples must be taken AFTER acquiring the mutex, never before."""
    (tmp_path / hjs.MAX_NAME).write_text("1", encoding="utf-8")
    clock = {"uptime": 100.0, "mono": 100.0}
    live_ident = ident_map({4242: ProcInfo("alive", 1_700_000_500.0)})

    def boot_fn() -> HostBoot:
        return HostBoot("windows", boot_id=boot_id, uptime_seconds=clock["uptime"])

    # Direct check: matching trusted boot_id is positive same-boot evidence even if uptime differs.
    if boot_id is not None:
        from heavy_job_slot._platform import is_earlier_boot

        earlier, _ = is_earlier_boot(
            {"boot_id": boot_id, "uptime_seconds": 103.0},
            HostBoot("windows", boot_id=boot_id, uptime_seconds=100.0),
        )
        assert earlier is False

    # 1. Contender starts when uptime=100; before contender gets the mutex, holder acquires at uptime=103.
    committed_holder: dict[str, str] = {}

    @contextlib.contextmanager
    def hook_commit_holder_before_lock(path, timeout):
        clock["uptime"] = 103.0
        clock["mono"] = 103.0
        res_holder = hjs.acquire(
            "agent-a",
            "build",
            directory=tmp_path,
            pid=4242,
            pid_started=1_700_000_500.0,
            now=T0,
            mono_fn=lambda: clock["mono"],
            mem_fn=mem_bytes(30 * hjs.GIB),
            identity_fn=live_ident,
            boot_fn=boot_fn,
        )
        assert res_holder.code == 0 and res_holder.lease_id
        committed_holder["lease_id"] = res_holder.lease_id
        with state_mod.file_mutex(path, timeout):
            yield

    contend = hjs.acquire(
        "agent-b",
        "e2e",
        directory=tmp_path,
        now=T0,
        mono_fn=lambda: clock["mono"],
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=live_ident,
        boot_fn=boot_fn,
        mutex_fn=hook_commit_holder_before_lock,
    )
    assert contend.code == hjs.EXIT_WAIT_BUSY == 75
    assert json.loads((tmp_path / hjs.LOCK_NAME).read_text(encoding="utf-8"))["agent"] == "agent-a"

    # Release seat 1 so we can test drain() and status() with a freshly committed seat at higher uptime.
    assert hjs.release("agent-a", committed_holder["lease_id"], directory=tmp_path).code == 0
    # Clear agent-b waiter so agent-a can re-acquire cleanly in the hook.
    (tmp_path / hjs.WAITERS_NAME).unlink(missing_ok=True)

    # 2. drain() must not see a stale pre-lock uptime and report drained while a live holder commits before lock.
    @contextlib.contextmanager
    def hook_commit_before_drain_lock(path, timeout):
        clock["uptime"] = 110.0
        clock["mono"] = 110.0
        res_holder = hjs.acquire(
            "agent-a",
            "build",
            directory=tmp_path,
            pid=4242,
            pid_started=1_700_000_500.0,
            now=_m(1),
            mono_fn=lambda: clock["mono"],
            mem_fn=mem_bytes(30 * hjs.GIB),
            identity_fn=live_ident,
            boot_fn=boot_fn,
        )
        assert res_holder.code == 0 and res_holder.lease_id
        committed_holder["lease_id"] = res_holder.lease_id
        with state_mod.file_mutex(path, timeout):
            yield

    dr = hjs.drain(
        "maint",
        directory=tmp_path,
        now=_m(1),
        identity_fn=live_ident,
        boot_fn=boot_fn,
        mutex_fn=hook_commit_before_drain_lock,
    )
    assert dr.code == 0
    assert "1 seat(s) still in use" in dr.message

    # 3. status() under drain must not use a stale pre-lock uptime to falsely report drained: true.
    @contextlib.contextmanager
    def hook_bump_holder_before_status_lock(path, timeout):
        # Simulate another holder having committed at a newer uptime (120.0) before status acquires lock.
        doc = json.loads((tmp_path / hjs.LOCK_NAME).read_text(encoding="utf-8"))
        clock["uptime"] = 120.0
        clock["mono"] = 120.0
        doc["uptime_seconds"] = 120.0
        (tmp_path / hjs.LOCK_NAME).write_text(json.dumps(doc), encoding="utf-8")
        with state_mod.file_mutex(path, timeout):
            yield

    st = hjs.status(
        directory=tmp_path,
        now=_m(2),
        mono_fn=lambda: clock["mono"],
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=live_ident,
        boot_fn=boot_fn,
        mutex_fn=hook_bump_holder_before_status_lock,
    )
    assert st["draining"] is True
    assert st["seats_in_use"] == 1
    assert st["drained"] is False

    # 4. Future-monotonic waiter committed while contender waits for lock must not be dropped.
    assert hjs.resume(directory=tmp_path).code == 0
    assert hjs.release("agent-a", committed_holder["lease_id"], directory=tmp_path).code == 0

    @contextlib.contextmanager
    def hook_enqueue_waiter_before_lock(path, timeout):
        clock["uptime"] = 130.0
        clock["mono"] = 130.0
        # Seed a valid waiter written at mono=130.0 while contender was waiting for the lock.
        waiter_doc = {
            "version": 2,
            "next_seq": 2,
            "uptime_seconds": 130.0,
            "waiters": {
                "agent-w": {
                    "agent": "agent-w",
                    "job": "queued-job",
                    "seq": 1,
                    "since": _m(3).isoformat(),
                    "last_seen": _m(3).isoformat(),
                    "last_seen_mono": 130.0,
                }
            },
        }
        if boot_id is not None:
            waiter_doc["boot_id"] = boot_id
        (tmp_path / hjs.WAITERS_NAME).write_text(json.dumps(waiter_doc), encoding="utf-8")
        with state_mod.file_mutex(path, timeout):
            yield

    contend_waiter = hjs.acquire(
        "agent-c",
        "deploy",
        directory=tmp_path,
        now=_m(3),
        mono_fn=lambda: clock["mono"],
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=live_ident,
        boot_fn=boot_fn,
        mutex_fn=hook_enqueue_waiter_before_lock,
    )
    assert contend_waiter.code == hjs.EXIT_WAIT_BUSY == 75
    assert "agent-w's turn" in contend_waiter.message



# --------------------------------------------------------------------------- Must-fix #6: safe drain


def test_safe_drain_with_two_live_jobs_and_racing_acquire(tmp_path):
    r1 = hjs.acquire("agent-a", "build", directory=tmp_path, now=T0, mem_fn=mem_bytes(32 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1)
    r2 = hjs.acquire("agent-b", "e2e", directory=tmp_path, now=_m(1), mem_fn=mem_bytes(32 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1)
    assert r1.code == 0 and r2.code == 0

    dr = hjs.drain("planned maintenance", directory=tmp_path, now=_m(2), boot_fn=lambda: BOOT_LINUX_1)
    assert dr.code == 0
    assert "2 seat(s) still in use" in dr.message
    assert "restart" not in dr.message.lower()

    # Racing acquire is refused with 75 and touches neither running seat.
    race = hjs.acquire("agent-c", "deploy", directory=tmp_path, now=_m(3), mem_fn=mem_bytes(40 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1)
    assert race.code == hjs.EXIT_WAIT_BUSY == 75
    assert "draining" in race.message.lower()
    assert "restart" not in race.message.lower()

    st1 = hjs.status(directory=tmp_path, now=_m(3), mem_fn=mem_bytes(32 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1)
    assert st1["draining"] is True
    assert st1["drain_reason"] == "planned maintenance"
    assert st1["seats_in_use"] == 2
    assert st1["drained"] is False
    assert "restart" not in hjs.format_status(st1).lower()

    # Running jobs release cleanly; still no new admissions while draining.
    assert hjs.release("agent-a", r1.lease_id, directory=tmp_path).code == 0
    assert hjs.acquire("agent-c", "deploy", directory=tmp_path, now=_m(4), mem_fn=mem_bytes(40 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1).code == 75
    assert hjs.release("agent-b", r2.lease_id, directory=tmp_path).code == 0

    st2 = hjs.status(directory=tmp_path, now=_m(5), mem_fn=mem_bytes(40 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1)
    assert st2["draining"] is True
    assert st2["seats_in_use"] == 0
    assert st2["drained"] is True
    assert "DRAINED" in hjs.format_status(st2)

    # Resume clears drain and restores normal admissions.
    res = hjs.resume(directory=tmp_path)
    assert res.code == 0
    r3 = hjs.acquire("agent-c", "deploy", directory=tmp_path, now=_m(6), mem_fn=mem_bytes(40 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1)
    assert r3.code == 0


def test_max_file_zero_means_drain_and_unreadable_cap_fails_closed_to_1(tmp_path):
    (tmp_path / hjs.MAX_NAME).write_text("0\n", encoding="utf-8")
    res = hjs.acquire("agent-a", "build", directory=tmp_path, now=T0, mem_fn=mem_bytes(40 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1)
    assert res.code == 75
    assert "draining" in res.message.lower()
    st = hjs.status(directory=tmp_path, now=T0, mem_fn=mem_bytes(40 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1)
    assert st["draining"] is True and st["drained"] is True and st["max_holders"] == 0

    # Replace max file with an unreadable directory -> MUST fail closed to 1, never open to 2!
    (tmp_path / hjs.MAX_NAME).unlink()
    (tmp_path / hjs.MAX_NAME).mkdir()
    assert hjs.read_max(tmp_path)[0] == 1
    assert hjs.acquire("agent-a", "build", directory=tmp_path, now=_m(1), mem_fn=mem_bytes(40 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1).code == 0
    assert hjs.acquire("agent-b", "e2e", directory=tmp_path, now=_m(2), mem_fn=mem_bytes(40 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1).code == 75


@pytest.mark.parametrize(
    "raw",
    [
        b'{"draining": 0}',
        b'{"draining": false}',
        b'{"draining": null}',
        b"{}",
        b"null",
        b'""',
        b"[]",
        b"\xff\xfe\x80\x81",
        b"not json at all",
    ],
    ids=[
        "draining-zero",
        "draining-false",
        "draining-null",
        "empty-object",
        "json-null",
        "json-empty-string",
        "json-array",
        "invalid-utf8",
        "non-json",
    ],
)
def test_malformed_drain_marker_fails_closed_until_resume(tmp_path, raw):
    (tmp_path / hjs.DRAIN_NAME).write_bytes(raw)
    res = hjs.acquire("agent-a", "build", directory=tmp_path, now=T0, mem_fn=mem_bytes(40 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1)
    assert res.code == hjs.EXIT_WAIT_BUSY == 75
    assert "draining" in res.message.lower()
    assert "malformed" in res.message.lower()
    assert not (tmp_path / hjs.LOCK_NAME).exists()

    st = hjs.status(directory=tmp_path, now=T0, mem_fn=mem_bytes(40 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1)
    assert st["draining"] is True
    assert st["drained"] is False
    assert any("malformed" in w.lower() for w in st["warnings"])

    # resume removes the malformed marker and restores normal admission.
    assert hjs.resume(directory=tmp_path).code == 0
    assert not (tmp_path / hjs.DRAIN_NAME).exists()
    ok = hjs.acquire("agent-a", "build", directory=tmp_path, now=_m(1), mem_fn=mem_bytes(40 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1)
    assert ok.code == 0


def test_non_integer_drain_marker_version_stays_malformed_until_resume(tmp_path):
    """A drain marker with float version 2.0 must fail closed as malformed (drained: False) until resume."""
    raw = json.dumps(
        {"version": 2.0, "draining": True, "reason": "maint", "since": T0.isoformat(timespec="seconds")}
    ).encode("utf-8")
    (tmp_path / hjs.DRAIN_NAME).write_bytes(raw)

    res = hjs.acquire("agent-a", "build", directory=tmp_path, now=T0, mem_fn=mem_bytes(40 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1)
    assert res.code == hjs.EXIT_WAIT_BUSY == 75
    assert "malformed" in res.message.lower()

    st = hjs.status(directory=tmp_path, now=T0, mem_fn=mem_bytes(40 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1)
    assert st["draining"] is True
    assert st["drained"] is False
    assert any("malformed" in w.lower() for w in st["warnings"])

    assert hjs.resume(directory=tmp_path).code == 0
    assert not (tmp_path / hjs.DRAIN_NAME).exists()
    ok = hjs.acquire("agent-a", "build", directory=tmp_path, now=_m(1), mem_fn=mem_bytes(40 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1)
    assert ok.code == 0


def test_resume_and_status_name_actual_cap_source_and_invalid_config(tmp_path, monkeypatch):
    """When cap is 0 via config/env with no heavy-slot.max file, resume/status/acquire must not blame heavy-slot.max;
    with invalid config, resume must distinguish marker removal from admissions being enabled."""
    monkeypatch.setenv("HEAVY_SLOT_MAX_SEATS", "0")
    assert hjs.drain("maint", directory=tmp_path, now=T0, boot_fn=lambda: BOOT_LINUX_1).code == 0
    res = hjs.resume(directory=tmp_path)
    assert res.code == 0
    assert "heavy-slot.max is still 0" not in res.message
    assert "configured" in res.message.lower() and "0" in res.message

    st = hjs.status(directory=tmp_path, now=T0, mem_fn=mem_bytes(40 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1)
    assert st["draining"] is True
    assert "heavy-slot.max is 0" not in st["drain_reason"]
    assert "configured" in st["drain_reason"].lower()

    acq = hjs.acquire("agent-a", "build", directory=tmp_path, now=T0, mem_fn=mem_bytes(40 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1)
    assert acq.code == 75
    assert "heavy-slot.max is 0" not in acq.message

    # Invalid config: resume clears drain marker but must not falsely claim admissions resumed.
    monkeypatch.delenv("HEAVY_SLOT_MAX_SEATS")
    (tmp_path / hjs.CONFIG_NAME).write_text('{"max_seats": 1.5}', encoding="utf-8")
    assert hjs.drain("maint", directory=tmp_path, now=T0, boot_fn=lambda: BOOT_LINUX_1).code == 0
    res_bad_cfg = hjs.resume(directory=tmp_path)
    assert res_bad_cfg.code == 0
    assert not (tmp_path / hjs.DRAIN_NAME).exists()
    assert "admissions resumed" not in res_bad_cfg.message.lower()
    assert "blocked" in res_bad_cfg.message.lower() or "invalid" in res_bad_cfg.message.lower()




@pytest.mark.parametrize(
    ("exc", "expected_code"),
    [
        (TimeoutError("busy"), hjs.EXIT_WAIT_BUSY),
        (OSError("lock failed"), hjs.EXIT_CANNOT_CHECK),
    ],
    ids=["mutex-timeout", "mutex-oserror"],
)
def test_status_without_mutex_reports_unknown_and_exits_nonzero(tmp_path, monkeypatch, capsys, exc, expected_code):
    """If status cannot take the mutex, it must report unknown and exit non-zero — never false drained."""
    assert hjs.drain("maintenance", directory=tmp_path, now=T0, boot_fn=lambda: BOOT_LINUX_1).code == 0

    @contextlib.contextmanager
    def failing_mutex(_path, timeout):
        raise exc
        yield  # pragma: no cover

    info = hjs.status(
        directory=tmp_path,
        now=T0,
        mem_fn=mem_bytes(40 * hjs.GIB),
        boot_fn=lambda: BOOT_LINUX_1,
        mutex_fn=failing_mutex,
    )
    assert info["state"] == "unknown"
    assert info["snapshot_consistent"] is False
    assert info["drained"] is None
    assert info["draining"] is None
    assert info["drain_state"] == "unknown"
    assert info["exit_code"] == expected_code
    text = hjs.format_status(info)
    assert "UNKNOWN" in text
    assert "is DRAINED" not in text

    monkeypatch.setattr(core, "file_mutex", failing_mutex)
    rc = hjs.main(["status", "--json", "--dir", str(tmp_path)])
    assert rc == expected_code
    data = json.loads(capsys.readouterr().out)
    assert data["state"] == "unknown"
    assert data["drained"] is None


def test_status_missing_directory_still_acquires_mutex(tmp_path):
    """Even when the state folder does not exist yet, status takes the mutex for a coherent snapshot."""
    missing = tmp_path / "does-not-exist-yet"
    locked = []

    @contextlib.contextmanager
    def spy_mutex(path, timeout):
        locked.append(path)
        with state_mod.file_mutex(path, timeout):
            yield

    info = hjs.status(
        directory=missing,
        now=T0,
        mem_fn=mem_bytes(40 * hjs.GIB),
        boot_fn=lambda: BOOT_LINUX_1,
        mutex_fn=spy_mutex,
    )
    assert locked == [missing / hjs.MUTEX_NAME]
    assert info["snapshot_consistent"] is True
    assert info["state"] == "free"


@pytest.mark.parametrize("first_winner", ["drain", "acquire"])
def test_drain_and_acquire_forced_lock_orderings(tmp_path, first_winner):
    """Force both mutex orderings between concurrent drain() and acquire() using barriers."""
    lock = threading.Lock()
    first_entered = threading.Event()
    allow_first_exit = threading.Event()
    second_waiting = threading.Event()
    results: dict[str, object] = {}

    def make_mutex(role: str):
        @contextlib.contextmanager
        def ordered_mutex(path, timeout):
            if role == first_winner:
                with lock:
                    with state_mod.file_mutex(path, timeout):
                        first_entered.set()
                        assert allow_first_exit.wait(timeout=5.0)
                        yield
            else:
                assert first_entered.wait(timeout=5.0)
                second_waiting.set()
                with lock:
                    with state_mod.file_mutex(path, timeout):
                        yield

        return ordered_mutex

    def run_drain():
        results["drain"] = hjs.drain(
            "race-test",
            directory=tmp_path,
            now=T0,
            boot_fn=lambda: BOOT_LINUX_1,
            mutex_fn=make_mutex("drain"),
        )

    def run_acquire():
        results["acquire"] = hjs.acquire(
            "agent-a",
            "build",
            directory=tmp_path,
            now=T0,
            mem_fn=mem_bytes(32 * hjs.GIB),
            boot_fn=lambda: BOOT_LINUX_1,
            mutex_fn=make_mutex("acquire"),
        )

    t1 = threading.Thread(target=run_drain)
    t2 = threading.Thread(target=run_acquire)
    t1.start()
    t2.start()
    assert second_waiting.wait(timeout=5.0)
    allow_first_exit.set()
    t1.join(timeout=5.0)
    t2.join(timeout=5.0)

    dr = results["drain"]
    acq = results["acquire"]
    assert isinstance(dr, hjs.ActionResult) and dr.code == 0
    assert isinstance(acq, hjs.AcquireResult)

    st = hjs.status(directory=tmp_path, now=T0, mem_fn=mem_bytes(32 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1)
    assert st["draining"] is True
    if first_winner == "drain":
        assert acq.code == hjs.EXIT_WAIT_BUSY == 75
        assert "draining" in acq.message.lower()
        assert st["seats_in_use"] == 0 and st["drained"] is True
    else:
        assert acq.code == 0 and acq.lease_id
        assert "1 seat(s) still in use" in dr.message
        assert st["seats_in_use"] == 1 and st["drained"] is False


# --------------------------------------------------------------------------- Must-fix #8: crash & I/O safety


@pytest.mark.parametrize(
    "raw",
    [
        b"\xff\xfe\x80\x81",  # invalid UTF-8
        b'{"agent": "agent-a", "job":',  # truncated JSON
        b"[]",  # JSON root not an object
        json.dumps({"agent": "agent-a", "job": "build"}).encode("utf-8"),  # missing lease_id / timestamps
        json.dumps(
            {
                "lease_id": "abc",
                "agent": "agent-a",
                "job": "build",
                "pid": "not-an-int",
                "acquired_at": T0.isoformat(),
                "expires_at": _m(90).isoformat(),
            }
        ).encode("utf-8"),  # schema-invalid pid
    ],
    ids=["invalid-utf8", "truncated-json", "non-object", "missing-fields", "bad-pid-type"],
)
def test_corrupt_or_schema_invalid_seat_fails_closed(tmp_path, raw):
    (tmp_path / hjs.LOCK_NAME).write_bytes(raw)
    res = hjs.acquire("agent-b", "e2e", directory=tmp_path, now=T0, mem_fn=mem_bytes(40 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1)
    assert res.code == hjs.EXIT_CANNOT_CHECK == 77
    assert "unreadable or invalid" in res.message
    st = hjs.status(directory=tmp_path, now=T0, mem_fn=mem_bytes(40 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1)
    assert st["state"] == "corrupt"
    assert st["seats"][0]["state"] == "corrupt"


def test_write_seat_before_popping_waiter_preserves_queue_on_write_failure(tmp_path, monkeypatch):
    # Seat 1 held by agent-a; agent-b joins queue; agent-a releases.
    r1 = hjs.acquire("agent-a", "build", directory=tmp_path, now=T0, mem_fn=mem_bytes(32 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1)
    (tmp_path / hjs.MAX_NAME).write_text("1", encoding="utf-8")
    assert hjs.acquire("agent-b", "e2e", directory=tmp_path, now=_m(1), mem_fn=mem_bytes(32 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1).code == 75
    assert hjs.release("agent-a", r1.lease_id, directory=tmp_path).code == 0

    real_write = core.write_json_atomic

    def failing_seat_write(path: Path, doc: dict) -> None:
        if path.name == hjs.LOCK_NAME:
            raise OSError("simulated disk full")
        real_write(path, doc)

    monkeypatch.setattr(core, "write_json_atomic", failing_seat_write)
    res = hjs.acquire("agent-b", "e2e", directory=tmp_path, now=_m(2), mem_fn=mem_bytes(32 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1)
    assert res.code == hjs.EXIT_CANNOT_CHECK == 77
    # agent-b MUST still be at the front of waiters.json!
    waiters = hjs.status(directory=tmp_path, now=_m(2), mem_fn=mem_bytes(32 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1)["waiters"]
    assert [w["agent"] for w in waiters] == ["agent-b"]


def test_waiter_cleanup_failure_returns_committed_lease_with_warning_and_reconciles_on_release(
    tmp_path, monkeypatch, capsys
):
    """If seat write succeeds but waiter queue cleanup fails, return 0 + lease_id + warning, and reconcile on release."""
    (tmp_path / hjs.MAX_NAME).write_text("1", encoding="utf-8")
    r1 = hjs.acquire("agent-a", "build", directory=tmp_path, now=T0, mem_fn=mem_bytes(32 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1)
    assert r1.code == 0 and r1.lease_id
    assert hjs.acquire("agent-b", "e2e", directory=tmp_path, now=_m(1), mem_fn=mem_bytes(32 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1).code == 75
    assert hjs.release("agent-a", r1.lease_id, directory=tmp_path).code == 0

    real_unlink = core.unlink_retry

    def failing_waiter_unlink(path: Path, *args, **kwargs) -> None:
        if path.name == hjs.WAITERS_NAME:
            raise PermissionError("waiter file locked")
        real_unlink(path, *args, **kwargs)

    monkeypatch.setattr(core, "unlink_retry", failing_waiter_unlink)
    res = hjs.acquire("agent-b", "e2e", directory=tmp_path, now=_m(2), mem_fn=mem_bytes(32 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1)
    assert res.code == 0
    assert res.lease_id is not None and res.seat == 1
    assert res.warning is not None and "waiter queue cleanup failed" in res.warning
    assert json.loads((tmp_path / hjs.LOCK_NAME).read_text(encoding="utf-8"))["lease_id"] == res.lease_id

    # Releasing agent-b reconciles its leftover waiter entry so agent-c is not ghost-blocked.
    monkeypatch.setattr(core, "unlink_retry", real_unlink)
    assert hjs.release("agent-b", res.lease_id, directory=tmp_path).code == 0
    assert not (tmp_path / hjs.WAITERS_NAME).exists()
    r_c = hjs.acquire("agent-c", "deploy", directory=tmp_path, now=_m(3), mem_fn=mem_bytes(32 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1)
    assert r_c.code == 0 and r_c.lease_id
    assert hjs.release("agent-c", r_c.lease_id, directory=tmp_path).code == 0

    # CLI prints the warning to stderr while returning 0 with the lease ID.
    r_hold = hjs.acquire("agent-a", "build", directory=tmp_path, now=_m(4), mem_fn=mem_bytes(32 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1)
    assert hjs.acquire("agent-b", "e2e", directory=tmp_path, now=_m(5), mem_fn=mem_bytes(32 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1).code == 75
    assert hjs.release("agent-a", r_hold.lease_id, directory=tmp_path).code == 0

    monkeypatch.setattr(cli, "acquire", lambda *a, **kw: hjs.AcquireResult(0, "ok msg", lease_id="lid-1", seat=1, warning="Warning: cleanup failed"))
    assert hjs.main(["acquire", "--dir", str(tmp_path), "agent-b", "e2e"]) == 0
    captured = capsys.readouterr()
    assert "Warning: cleanup failed" in captured.err


def test_mutex_exit_error_after_commit_still_returns_lease_id_and_warning(tmp_path):
    """If mutex unlock/close raises OSError after the seat is committed, acquire must still return 0 + lease_id + warning."""

    @contextlib.contextmanager
    def exit_failing_mutex(path, timeout):
        with state_mod.file_mutex(path, timeout):
            yield
        raise OSError("simulated unlock/close failure")

    res = hjs.acquire(
        "agent-a",
        "build",
        directory=tmp_path,
        now=T0,
        mem_fn=mem_bytes(32 * hjs.GIB),
        boot_fn=lambda: BOOT_LINUX_1,
        mutex_fn=exit_failing_mutex,
    )
    disk_doc = json.loads((tmp_path / hjs.LOCK_NAME).read_text(encoding="utf-8"))
    assert res.code == hjs.EXIT_OK == 0
    assert res.lease_id == disk_doc["lease_id"]
    assert res.seat == 1
    assert res.lease_id in res.message
    assert res.warning is not None and "simulated unlock/close failure" in res.warning
    # Caller can release cleanly using the returned lease ID.
    assert hjs.release("agent-a", res.lease_id, directory=tmp_path).code == 0
    assert not (tmp_path / hjs.LOCK_NAME).exists()



def test_write_json_atomic_fsyncs_and_cleans_up_temp_files_on_failure(tmp_path, monkeypatch):
    fsync_calls = []
    real_fsync = os.fsync

    def spy_fsync(fd):
        fsync_calls.append(fd)
        return real_fsync(fd)

    monkeypatch.setattr(state_mod.os, "fsync", spy_fsync)
    target = tmp_path / "good.json"
    state_mod.write_json_atomic(target, {"ok": True})
    assert len(fsync_calls) >= 1
    assert list(tmp_path.glob("*.tmp")) == []

    # Simulate persistent replace failure -> temp file MUST be cleaned up.
    def always_fail_replace(_src, _dst):
        raise PermissionError("locked")

    monkeypatch.setattr(state_mod.os, "replace", always_fail_replace)
    monkeypatch.setattr(state_mod.time, "sleep", lambda _s: None)
    with pytest.raises(PermissionError):
        state_mod.write_json_atomic(tmp_path / "fail.json", {"ok": False})
    assert list(tmp_path.glob("*.tmp")) == []


def test_windows_sharing_violation_retries_on_read_and_unlink(tmp_path, monkeypatch):
    target = tmp_path / "retry.json"
    target.write_text('{"k": 1}', encoding="utf-8")

    # Retry read_bytes_retry on transient PermissionError
    real_open = open
    read_attempts = {"n": 0}

    def flaky_open(path, mode="r", *args, **kwargs):
        if Path(path) == target and "rb" in mode:
            read_attempts["n"] += 1
            if read_attempts["n"] < 3:
                raise PermissionError("sharing violation")
        return real_open(path, mode, *args, **kwargs)

    monkeypatch.setattr("builtins.open", flaky_open)
    monkeypatch.setattr(state_mod.time, "sleep", lambda _s: None)
    assert state_mod.read_json(target) == {"k": 1}
    assert read_attempts["n"] == 3

    # Retry unlink_retry on transient PermissionError
    real_unlink = Path.unlink
    unlink_attempts = {"n": 0}

    def flaky_unlink(self, *args, **kwargs):
        if self == target:
            unlink_attempts["n"] += 1
            if unlink_attempts["n"] < 3:
                raise PermissionError("sharing violation")
        return real_unlink(self, *args, **kwargs)

    monkeypatch.setattr(Path, "unlink", flaky_unlink)
    state_mod.unlink_retry(target)
    assert unlink_attempts["n"] == 3
    assert not target.exists()


# --------------------------------------------------------------------------- Must-fix #9: agent & job names


@pytest.mark.parametrize("bad_agent", ["", "   ", "\t\n"])
def test_empty_or_whitespace_agent_rejected(tmp_path, bad_agent):
    res = hjs.acquire(bad_agent, "build", directory=tmp_path, now=T0, mem_fn=mem_bytes(32 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1)
    assert res.code == hjs.EXIT_USAGE == 2
    assert not (tmp_path / hjs.LOCK_NAME).exists()

    rel = hjs.release(bad_agent, "some-lease", directory=tmp_path)
    assert rel.code == hjs.EXIT_USAGE == 2


def test_padded_and_mixed_case_agent_names_enforce_one_seat_per_agent(tmp_path):
    r1 = hjs.acquire("  agent-a  ", " build ", directory=tmp_path, now=T0, mem_fn=mem_bytes(32 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1)
    assert r1.code == 0 and r1.lease_id
    doc = json.loads((tmp_path / hjs.LOCK_NAME).read_text(encoding="utf-8"))
    assert doc["agent"] == "agent-a" and doc["job"] == "build"

    r2 = hjs.acquire("AGENT-A", "e2e", directory=tmp_path, now=_m(1), mem_fn=mem_bytes(32 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1)
    assert r2.code == 75
    assert not (tmp_path / hjs.SEAT2_NAME).exists()

    # Release with padded/different case works with matching lease_id.
    assert hjs.release("  Agent-A ", r1.lease_id, directory=tmp_path).code == 0


def test_invalid_or_dead_pid_rejected_on_acquire(tmp_path):
    assert hjs.acquire("agent-a", "build", directory=tmp_path, pid=0, now=T0, mem_fn=mem_bytes(32 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1).code == 2
    assert hjs.acquire("agent-a", "build", directory=tmp_path, pid=-5, now=T0, mem_fn=mem_bytes(32 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1).code == 2
    dead = hjs.acquire(
        "agent-a",
        "build",
        directory=tmp_path,
        pid=99999,
        now=T0,
        mem_fn=mem_bytes(32 * hjs.GIB),
        identity_fn=ident_map({99999: ProcInfo("gone", detail="no such process")}),
        boot_fn=lambda: BOOT_LINUX_1,
    )
    assert dead.code == 2


@pytest.mark.parametrize(
    "argv_fn",
    [
        lambda d: ["run", "--dir", str(d), "agent-a", "build", "--", "pytest", "--dir", "/child", "--", "-k", "x"],
        lambda d: ["run", "agent-a", "build", "--dir", str(d), "--", "pytest", "--dir", "/child", "--", "-k", "x"],
        lambda d: ["run", "agent-a", "--dir", str(d), "build", "--", "pytest", "--dir", "/child", "--", "-k", "x"],
        lambda d: ["run", "agent-a", "build", f"--dir={d}", "--", "pytest", "--dir", "/child", "--", "-k", "x"],
    ],
    ids=["dir-before", "dir-after", "dir-between", "dir-equals-after"],
)
def test_cli_run_parses_options_anywhere_before_double_dash_and_preserves_command(tmp_path, monkeypatch, argv_fn):
    seen = {}

    def fake_run(agent, job, child_argv, *, directory=None, **_kw):
        seen["agent"] = agent
        seen["job"] = job
        seen["child_argv"] = child_argv
        seen["directory"] = directory
        return 0

    monkeypatch.setattr(cli, "run", fake_run)
    rc = hjs.main(argv_fn(tmp_path))
    assert rc == 0
    assert seen == {
        "agent": "agent-a",
        "job": "build",
        "child_argv": ["pytest", "--dir", "/child", "--", "-k", "x"],
        "directory": str(tmp_path),
    }


def test_cli_run_rejects_unknown_option_before_double_dash_without_touching_state(tmp_path, monkeypatch):
    called = []
    monkeypatch.setattr(cli, "run", lambda *a, **kw: called.append((a, kw)) or 0)
    with pytest.raises(SystemExit) as exc:
        hjs.main(["run", "agent-a", "build", "--unknown-flag", "--", "echo", "hi"])
    assert exc.value.code == 2
    assert called == []


def test_run_message_does_not_tell_user_to_release_while_running(tmp_path, capsys):
    class QuickChild:
        pid = 54321

        def wait(self):
            return 0

    rc = hjs.run(
        "agent-a",
        "build",
        ["fake-cmd"],
        directory=tmp_path,
        now=T0,
        mem_fn=mem_bytes(32 * hjs.GIB),
        identity_fn=lambda _p: ProcInfo("alive", 1000.0),
        boot_fn=lambda: BOOT_LINUX_1,
        popen_fn=lambda _argv: QuickChild(),
    )
    assert rc == 0
    err = capsys.readouterr().err
    assert "Release it with your lease ID when the job ends" not in err
    assert "automatically" in err.lower()
    assert "abnormally" in err.lower()

    # acquire still keeps its manual release instruction.
    acq = hjs.acquire("agent-a", "build", directory=tmp_path, now=T0, mem_fn=mem_bytes(32 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1)
    assert acq.code == 0 and "Release it with your lease ID when the job ends." in acq.message


def test_run_recovery_commands_include_resolved_dir_and_quoted_args(tmp_path, monkeypatch, capsys):
    """Printed release recovery commands in run() must include resolved --dir when non-default, with agent and lease ID quoted."""
    seen_lease = {}

    class InspectChild:
        pid = 54322

        def wait(self):
            doc = json.loads((tmp_path / hjs.LOCK_NAME).read_text(encoding="utf-8"))
            seen_lease["id"] = doc["lease_id"]
            return 0

    rc = hjs.run(
        "agent-a",
        "build",
        ["fake-cmd"],
        directory=tmp_path,
        now=T0,
        mem_fn=mem_bytes(32 * hjs.GIB),
        identity_fn=lambda _p: ProcInfo("alive", 1000.0),
        boot_fn=lambda: BOOT_LINUX_1,
        popen_fn=lambda _argv: InspectChild(),
    )
    assert rc == 0
    err = capsys.readouterr().err
    from heavy_job_slot import _state

    expected = _state.format_cli_command("release", "agent-a", seen_lease["id"], folder=tmp_path)
    assert expected in err

    # Failed post-child release also includes --dir and quoted args.
    monkeypatch.setattr(cli, "release", lambda *_a, **_kw: hjs.ActionResult(hjs.EXIT_WAIT_BUSY, "busy"))
    rc2 = hjs.run(
        "agent-a",
        "build",
        ["fake-cmd"],
        directory=tmp_path,
        now=T0,
        mem_fn=mem_bytes(32 * hjs.GIB),
        identity_fn=lambda _p: ProcInfo("alive", 1000.0),
        boot_fn=lambda: BOOT_LINUX_1,
        popen_fn=lambda _argv: InspectChild(),
    )
    assert rc2 == 0
    err2 = capsys.readouterr().err
    expected2 = _state.format_cli_command("release", "agent-a", seen_lease["id"], folder=tmp_path)
    assert err2.count(expected2) == 2



def test_run_attach_child_retries_transient_failure_then_persists(tmp_path, monkeypatch, capsys):
    real_attach = cli.attach_child
    attempts = {"n": 0}

    def flaky_attach(*args, **kwargs):
        attempts["n"] += 1
        if attempts["n"] < 3:
            return False
        return real_attach(*args, **kwargs)

    seen_doc = {}

    class InspectChild:
        pid = 61234

        def wait(self):
            seen_doc.update(json.loads((tmp_path / hjs.LOCK_NAME).read_text(encoding="utf-8")))
            return 0

    monkeypatch.setattr(cli, "attach_child", flaky_attach)
    monkeypatch.setattr(cli.time, "sleep", lambda _s: None)
    rc = hjs.run(
        "agent-a",
        "build",
        ["fake-cmd"],
        directory=tmp_path,
        now=T0,
        mem_fn=mem_bytes(32 * hjs.GIB),
        identity_fn=lambda _p: ProcInfo("alive", 1000.0),
        boot_fn=lambda: BOOT_LINUX_1,
        popen_fn=lambda _argv: InspectChild(),
    )
    assert rc == 0
    assert attempts["n"] == 3
    assert seen_doc["child_pid"] == 61234
    assert seen_doc["launching"] is False
    assert "could not persist child PID" not in capsys.readouterr().err
    assert not (tmp_path / hjs.LOCK_NAME).exists()


def test_run_attach_child_persistent_failure_warns_and_keeps_reservation(tmp_path, monkeypatch, capsys):
    attempts = {"n": 0}

    def always_fail_attach(*_args, **_kwargs):
        attempts["n"] += 1
        return False

    seen_doc = {}

    class InspectChild:
        pid = 61235

        def wait(self):
            seen_doc.update(json.loads((tmp_path / hjs.LOCK_NAME).read_text(encoding="utf-8")))
            # Even if wrapper were gone mid-flight, launching=True keeps the seat reserved.
            ev = hjs.slot_state(
                seen_doc,
                _m(5),
                identity_fn=ident_map({seen_doc["pid"]: ProcInfo("gone")}),
                boot=BOOT_LINUX_1,
            )
            assert ev.state == "held"
            return 0

    monkeypatch.setattr(cli, "attach_child", always_fail_attach)
    monkeypatch.setattr(cli.time, "sleep", lambda _s: None)
    rc = hjs.run(
        "agent-a",
        "build",
        ["fake-cmd"],
        directory=tmp_path,
        now=T0,
        mem_fn=mem_bytes(32 * hjs.GIB),
        identity_fn=lambda _p: ProcInfo("alive", 1000.0),
        boot_fn=lambda: BOOT_LINUX_1,
        popen_fn=lambda _argv: InspectChild(),
    )
    assert rc == 0
    assert attempts["n"] == cli.ATTACH_CHILD_RETRIES
    assert seen_doc["launching"] is True
    assert seen_doc["child_pid"] is None
    err = capsys.readouterr().err
    assert "Warning: could not persist child PID 61235" in err
    assert "keeping launch reservation" in err
    assert not (tmp_path / hjs.LOCK_NAME).exists()


def test_run_installs_signal_handlers_before_identity_lookup_and_spawn(tmp_path, monkeypatch):
    """Signal handlers must be installed before wrapper identity lookup and before spawning the child."""
    events: list[str] = []
    real_signal = signal.signal
    installed: dict[int, object] = {}

    def spy_signal(sig, handler):
        if sig in installed:
            events.append(f"restore-{sig}")
        else:
            installed[sig] = handler
            events.append(f"install-{sig}")
        return real_signal(sig, handler)

    def spy_identity(pid):
        events.append("identity-wrapper" if pid == os.getpid() else "identity-child")
        return ProcInfo("alive", 1000.0)

    class QuickChild:
        pid = 62001

        def wait(self):
            events.append("wait")
            return 0

    def spy_popen(_argv):
        events.append("spawn")
        return QuickChild()

    monkeypatch.setattr(cli.signal, "signal", spy_signal)
    rc = hjs.run(
        "agent-a",
        "build",
        ["fake-cmd"],
        directory=tmp_path,
        now=T0,
        mem_fn=mem_bytes(32 * hjs.GIB),
        identity_fn=spy_identity,
        boot_fn=lambda: BOOT_LINUX_1,
        popen_fn=spy_popen,
    )
    assert rc == 0
    first_install = min(i for i, e in enumerate(events) if e.startswith("install-"))
    assert first_install < events.index("identity-wrapper") < events.index("spawn") < events.index("identity-child")
    assert any(e.startswith("restore-") for e in events)
    assert max(i for i, e in enumerate(events) if e.startswith("restore-")) > events.index("wait")


def test_run_posix_signal_in_startup_window_defers_and_forwards_once(tmp_path, monkeypatch):
    """POSIX SIGTERM during spawn defers handoff; SIGINT during child identity lookup forwards once."""
    monkeypatch.setattr(cli, "_is_windows", lambda: False)
    handlers: dict[int, object] = {}
    real_signal = signal.signal

    def capture_signal(sig, handler):
        if callable(handler):
            handlers[sig] = handler
        return real_signal(sig, handler)

    forwarded: list[int] = []

    class SignalChild:
        pid = 62002

        def send_signal(self, sig):
            forwarded.append(sig)

        def wait(self):
            # Simulate child terminating due to SIGTERM (-15 on POSIX).
            return -int(signal.SIGTERM)

    def spawn_with_sigterm(_argv):
        # Signal arrives during spawn before child_ref is set -> must be deferred, then flushed.
        handlers[signal.SIGTERM](signal.SIGTERM, None)
        return SignalChild()

    def identity_with_sigint(pid):
        if pid == 62002:
            # Signal arrives during child identity lookup -> must be forwarded immediately.
            handlers[signal.SIGINT](signal.SIGINT, None)
        return ProcInfo("alive", 1000.0)

    monkeypatch.setattr(cli.signal, "signal", capture_signal)
    rc = hjs.run(
        "agent-a",
        "build",
        ["fake-cmd"],
        directory=tmp_path,
        now=T0,
        mem_fn=mem_bytes(32 * hjs.GIB),
        identity_fn=identity_with_sigint,
        boot_fn=lambda: BOOT_LINUX_1,
        popen_fn=spawn_with_sigterm,
    )
    assert forwarded == [signal.SIGTERM, signal.SIGINT]
    assert rc == 128 + int(signal.SIGTERM)
    assert not (tmp_path / hjs.LOCK_NAME).exists()


def test_run_signal_before_spawn_aborts_cleanly_without_starting_child(tmp_path, monkeypatch):
    """If interrupted before spawn, run() does not start the child and leaves no held seat."""
    handlers: dict[int, object] = {}
    real_signal = signal.signal

    def capture_signal(sig, handler):
        if callable(handler):
            handlers[sig] = handler
        return real_signal(sig, handler)

    spawned = []

    def identity_interrupted(_pid):
        handlers[signal.SIGINT](signal.SIGINT, None)
        return ProcInfo("alive", 1000.0)

    monkeypatch.setattr(cli.signal, "signal", capture_signal)
    rc = hjs.run(
        "agent-a",
        "build",
        ["fake-cmd"],
        directory=tmp_path,
        now=T0,
        mem_fn=mem_bytes(32 * hjs.GIB),
        identity_fn=identity_interrupted,
        boot_fn=lambda: BOOT_LINUX_1,
        popen_fn=lambda argv: spawned.append(argv),
    )
    assert rc == 128 + int(signal.SIGINT)
    assert spawned == []
    assert not (tmp_path / hjs.LOCK_NAME).exists()


def test_run_windows_ctrl_c_during_executable_lookup_aborts_without_starting_child(tmp_path, monkeypatch, capsys):
    """On Windows, Ctrl+C arriving during shutil.which must abort before spawn and exit 128 + SIGINT."""
    monkeypatch.setattr(cli, "_is_windows", lambda: True)
    handlers: dict[int, object] = {}
    real_signal = signal.signal

    def capture_signal(sig, handler):
        if callable(handler):
            handlers[sig] = handler
        return real_signal(sig, handler)

    spawned = []

    def slow_which(cmd):
        handlers[signal.SIGINT](signal.SIGINT, None)
        return cmd

    monkeypatch.setattr(cli.signal, "signal", capture_signal)
    monkeypatch.setattr(cli.shutil, "which", slow_which)
    rc = hjs.run(
        "agent-a",
        "build",
        ["fake-cmd"],
        directory=tmp_path,
        now=T0,
        mem_fn=mem_bytes(32 * hjs.GIB),
        identity_fn=lambda _p: ProcInfo("alive", 1000.0),
        boot_fn=lambda: BOOT_LINUX_1,
        popen_fn=lambda argv: spawned.append(argv),
    )
    assert rc == 128 + int(signal.SIGINT)
    assert spawned == []
    assert not (tmp_path / hjs.LOCK_NAME).exists()
    assert "released the heavy-job seat" in capsys.readouterr().err

    # If release fails during pre-spawn cancellation, stderr must warn and include the --dir recovery command.
    monkeypatch.setattr(cli, "release", lambda *_a, **_kw: hjs.ActionResult(hjs.EXIT_WAIT_BUSY, "busy"))
    rc2 = hjs.run(
        "agent-a",
        "build",
        ["fake-cmd"],
        directory=tmp_path,
        now=T0,
        mem_fn=mem_bytes(32 * hjs.GIB),
        identity_fn=lambda _p: ProcInfo("alive", 1000.0),
        boot_fn=lambda: BOOT_LINUX_1,
        popen_fn=lambda argv: spawned.append(argv),
    )
    assert rc2 == 128 + int(signal.SIGINT)
    assert spawned == []
    err2 = capsys.readouterr().err
    assert "released the heavy-job seat" not in err2
    assert "could not release" in err2.lower()
    assert "--dir" in err2 and str(tmp_path.resolve()) in err2


def test_run_posix_keeps_caller_terminal_session_by_default_and_supports_opt_in_isolation(tmp_path, monkeypatch):
    """On POSIX, run() must NOT start a new session by default (preserving /dev/tty and foreground Ctrl+C);
    session isolation is opt-in via --isolate-session / isolate_session=True."""
    monkeypatch.setattr(cli, "_is_windows", lambda: False)
    popen_calls: list[tuple[list[str], dict]] = []
    forwarded: list[int] = []
    handlers: dict[int, object] = {}
    real_signal = signal.signal

    def capture_signal(sig, handler):
        if callable(handler):
            handlers[sig] = handler
        return real_signal(sig, handler)

    class FakeChild:
        pid = 62010

        def send_signal(self, sig):
            forwarded.append(sig)

        def wait(self):
            # Simulate terminal Ctrl+C and wrapper SIGTERM while child is running.
            handlers[signal.SIGINT](signal.SIGINT, None)
            handlers[signal.SIGTERM](signal.SIGTERM, None)
            return 0

    def spy_popen(argv, **kwargs):
        popen_calls.append((list(argv), dict(kwargs)))
        return FakeChild()

    monkeypatch.setattr(cli.signal, "signal", capture_signal)
    monkeypatch.setattr(cli.subprocess, "Popen", spy_popen)

    # 1. Default POSIX mode in terminal foreground group: no start_new_session, SIGINT not double-sent, SIGTERM forwarded.
    if hasattr(cli, "_in_terminal_foreground_group"):
        monkeypatch.setattr(cli, "_in_terminal_foreground_group", lambda: True)
    elif hasattr(cli, "_has_controlling_tty"):
        monkeypatch.setattr(cli, "_has_controlling_tty", lambda: True)
    rc = hjs.run(
        "agent-a",
        "build",
        ["fake-cmd", "--arg"],
        directory=tmp_path,
        now=T0,
        mem_fn=mem_bytes(32 * hjs.GIB),
        identity_fn=lambda _p: ProcInfo("alive", 1000.0),
        boot_fn=lambda: BOOT_LINUX_1,
        popen_fn=cli.subprocess.Popen,
    )
    assert rc == 0
    assert len(popen_calls) == 1
    assert not popen_calls[0][1].get("start_new_session")
    assert forwarded == [signal.SIGTERM]

    # 2. Opt-in isolate_session=True on POSIX: passes start_new_session=True and forwards both SIGINT and SIGTERM.
    popen_calls.clear()
    forwarded.clear()
    rc_iso = hjs.run(
        "agent-a",
        "build",
        ["fake-cmd", "--arg"],
        directory=tmp_path,
        now=T0,
        mem_fn=mem_bytes(32 * hjs.GIB),
        identity_fn=lambda _p: ProcInfo("alive", 1000.0),
        boot_fn=lambda: BOOT_LINUX_1,
        popen_fn=cli.subprocess.Popen,
        isolate_session=True,
    )
    assert rc_iso == 0
    assert len(popen_calls) == 1
    assert popen_calls[0][1].get("start_new_session") is True
    assert forwarded == [signal.SIGINT, signal.SIGTERM]

    # 3. CLI parses --isolate-session before `--` and passes isolate_session=True to run().
    seen_cli: dict[str, object] = {}

    def fake_run(agent, job, child_argv, *, directory=None, isolate_session=False, **_kw):
        seen_cli.update({"agent": agent, "job": job, "argv": child_argv, "dir": directory, "isolate": isolate_session})
        return 0

    monkeypatch.setattr(cli, "run", fake_run)
    assert hjs.main(["run", "agent-a", "build", "--isolate-session", "--dir", str(tmp_path), "--", "cmd", "--x"]) == 0
    assert seen_cli == {
        "agent": "agent-a",
        "job": "build",
        "argv": ["cmd", "--x"],
        "dir": str(tmp_path),
        "isolate": True,
    }


def test_run_posix_single_signal_delivery_rule_startup_and_redirected_streams(tmp_path, monkeypatch):
    """POSIX queued startup signals and steady-state signals must use one foreground-group rule
    (not isatty()), avoiding double Ctrl+C during startup or when stdio is redirected."""
    monkeypatch.setattr(cli, "_is_windows", lambda: False)

    # Simulate all three standard streams redirected (isatty() == False) while STILL in the
    # controlling terminal's foreground process group.
    import io

    monkeypatch.setattr(cli.sys, "stdin", io.StringIO())
    monkeypatch.setattr(cli.sys, "stdout", io.StringIO())
    monkeypatch.setattr(cli.sys, "stderr", io.StringIO())

    # Verify _in_terminal_foreground_group uses /dev/tty + tcgetpgrp == getpgrp (independent of isatty()).
    if hasattr(cli, "_in_terminal_foreground_group"):
        opened: list[str] = []
        closed: list[int] = []
        monkeypatch.setattr(cli.os, "open", lambda path, flags: (opened.append(path), 42)[1])
        monkeypatch.setattr(cli.os, "close", lambda fd: closed.append(fd))
        monkeypatch.setattr(cli.os, "tcgetpgrp", lambda fd: 9999, raising=False)
        monkeypatch.setattr(cli.os, "getpgrp", lambda: 9999, raising=False)
        assert cli._in_terminal_foreground_group() is True
        assert opened == ["/dev/tty"] and closed == [42]
        monkeypatch.setattr(cli.os, "getpgrp", lambda: 8888, raising=False)
        assert cli._in_terminal_foreground_group() is False
        monkeypatch.undo()
        monkeypatch.setattr(cli, "_is_windows", lambda: False)
        monkeypatch.setattr(cli.sys, "stdin", io.StringIO())
        monkeypatch.setattr(cli.sys, "stdout", io.StringIO())
        monkeypatch.setattr(cli.sys, "stderr", io.StringIO())

    handlers: dict[int, object] = {}
    real_signal = signal.signal

    def capture_signal(sig, handler):
        if callable(handler):
            handlers[sig] = handler
        return real_signal(sig, handler)

    monkeypatch.setattr(cli.signal, "signal", capture_signal)

    # 1. Default mode in foreground pgrp: terminal broadcasts SIGINT to both child and wrapper
    #    DURING Popen (before child_ref.append) AND again during steady-state wait().
    #    Each Ctrl+C must reach the child only once (terminal delivery only; zero wrapper re-forwards),
    #    while queued SIGTERM IS still forwarded.
    if hasattr(cli, "_in_terminal_foreground_group"):
        monkeypatch.setattr(cli, "_in_terminal_foreground_group", lambda: True)

    deliveries: list[tuple[str, int]] = []

    class FakeChildFg:
        pid = 62101

        def send_signal(self, sig):
            deliveries.append(("wrapper_forward", sig))

        def wait(self):
            # Steady-state terminal Ctrl+C while stdio is redirected: terminal delivers once, wrapper must not resend.
            deliveries.append(("terminal_broadcast", signal.SIGINT))
            handlers[signal.SIGINT](signal.SIGINT, None)
            return 0

    def popen_with_startup_broadcast(argv, **kwargs):
        child = FakeChildFg()
        # Simulate terminal broadcasting SIGINT to foreground group after fork() and before Popen returns,
        # plus a SIGTERM queued in the same window.
        deliveries.append(("terminal_broadcast", signal.SIGINT))
        handlers[signal.SIGINT](signal.SIGINT, None)
        handlers[signal.SIGTERM](signal.SIGTERM, None)
        return child

    rc = hjs.run(
        "agent-a",
        "build",
        ["fake-cmd"],
        directory=tmp_path,
        now=T0,
        mem_fn=mem_bytes(32 * hjs.GIB),
        identity_fn=lambda _p: ProcInfo("alive", 1000.0),
        boot_fn=lambda: BOOT_LINUX_1,
        popen_fn=popen_with_startup_broadcast,
    )
    assert rc == 0
    assert deliveries == [
        ("terminal_broadcast", signal.SIGINT),
        ("wrapper_forward", signal.SIGTERM),
        ("terminal_broadcast", signal.SIGINT),
    ]

    # 2. Isolated mode (--isolate-session): child is outside terminal foreground group, so terminal
    #    only hits wrapper; wrapper MUST forward both startup-queued and steady-state SIGINT once each.
    deliveries.clear()

    class FakeChildIso:
        pid = 62102

        def send_signal(self, sig):
            deliveries.append(("wrapper_forward", sig))

        def wait(self):
            handlers[signal.SIGINT](signal.SIGINT, None)
            return 0

    def popen_iso(argv, **kwargs):
        assert kwargs.get("start_new_session") is True
        handlers[signal.SIGINT](signal.SIGINT, None)
        return FakeChildIso()

    rc_iso = hjs.run(
        "agent-a",
        "build",
        ["fake-cmd"],
        directory=tmp_path,
        now=T0,
        mem_fn=mem_bytes(32 * hjs.GIB),
        identity_fn=lambda _p: ProcInfo("alive", 1000.0),
        boot_fn=lambda: BOOT_LINUX_1,
        popen_fn=popen_iso,
        isolate_session=True,
    )
    assert rc_iso == 0
    assert deliveries == [
        ("wrapper_forward", signal.SIGINT),
        ("wrapper_forward", signal.SIGINT),
    ]

    # 3. Outside foreground group (e.g. background job or no controlling TTY): wrapper forwards SIGINT.
    if hasattr(cli, "_in_terminal_foreground_group"):
        monkeypatch.setattr(cli, "_in_terminal_foreground_group", lambda: False)
    deliveries.clear()
    rc_bg = hjs.run(
        "agent-a",
        "build",
        ["fake-cmd"],
        directory=tmp_path,
        now=T0,
        mem_fn=mem_bytes(32 * hjs.GIB),
        identity_fn=lambda _p: ProcInfo("alive", 1000.0),
        boot_fn=lambda: BOOT_LINUX_1,
        popen_fn=lambda argv, **kwargs: (handlers[signal.SIGINT](signal.SIGINT, None), FakeChildIso())[1],
    )
    assert rc_bg == 0
    assert deliveries == [
        ("wrapper_forward", signal.SIGINT),
        ("wrapper_forward", signal.SIGINT),
    ]

    # 4. SIGINT before child exists (during shutil.which) aborts startup, releases seat, never spawns child.
    spawned: list[object] = []

    def interrupted_which(cmd):
        handlers[signal.SIGINT](signal.SIGINT, None)
        return cmd

    monkeypatch.setattr(cli.shutil, "which", interrupted_which)
    rc_pre = hjs.run(
        "agent-a",
        "build",
        ["fake-cmd"],
        directory=tmp_path,
        now=T0,
        mem_fn=mem_bytes(32 * hjs.GIB),
        identity_fn=lambda _p: ProcInfo("alive", 1000.0),
        boot_fn=lambda: BOOT_LINUX_1,
        popen_fn=lambda argv, **kwargs: spawned.append(argv),
    )
    assert rc_pre == 128 + int(signal.SIGINT)
    assert spawned == []
    assert not (tmp_path / hjs.LOCK_NAME).exists()


@pytest.mark.skipif(os.name == "nt", reason="POSIX pseudoterminal test runs on Linux/POSIX")
@pytest.mark.parametrize("mode", ["default_tty", "redirected_stdio", "isolated"])
def test_run_posix_pty_ctrl_c_delivered_once_across_modes(tmp_path, mode):
    """Real Linux PTY test: Ctrl+C (0x03) must reach the wrapped child exactly once in default TTY mode,
    in default mode with all three stdio streams redirected to /dev/null, and in --isolate-session mode."""
    import errno
    import fcntl
    import pty
    import select
    import sys
    import termios
    import time

    slot_dir = tmp_path / f"slot-{mode}"
    slot_dir.mkdir()
    ready_file = tmp_path / f"ready-{mode}.txt"
    count_file = tmp_path / f"count-{mode}.txt"

    child_script = tmp_path / f"child-{mode}.py"
    child_script.write_text(
        "import os, signal, sys, time\n"
        "from pathlib import Path\n"
        "ready_file, count_file = Path(sys.argv[1]), Path(sys.argv[2])\n"
        "hits = []\n"
        "signal.signal(signal.SIGINT, lambda s, _f: hits.append(s))\n"
        "ready_file.write_text(str(os.getpid()), encoding='utf-8')\n"
        "deadline = time.monotonic() + 8.0\n"
        "while not hits and time.monotonic() < deadline:\n"
        "    time.sleep(0.02)\n"
        "time.sleep(0.25)\n"
        "count_file.write_text(str(len(hits)), encoding='utf-8')\n",
        encoding="utf-8",
    )

    launcher_script = tmp_path / f"launcher-{mode}.py"
    launcher_script.write_text(
        "import fcntl, os, sys, termios\n"
        "import heavy_job_slot as hjs\n"
        "from heavy_job_slot import HostBoot, MemoryReading\n"
        "slave_name, mode, slot_dir, child_py, ready_f, count_f = sys.argv[1:7]\n"
        "tty_fd = os.open(slave_name, os.O_RDWR)\n"
        "fcntl.ioctl(tty_fd, termios.TIOCSCTTY, 0)\n"
        "if mode == 'redirected_stdio':\n"
        "    devnull = os.open(os.devnull, os.O_RDWR)\n"
        "    for fd in (0, 1, 2):\n"
        "        os.dup2(devnull, fd)\n"
        "    os.close(devnull)\n"
        "else:\n"
        "    for fd in (0, 1, 2):\n"
        "        os.dup2(tty_fd, fd)\n"
        "if tty_fd > 2:\n"
        "    os.close(tty_fd)\n"
        "rc = hjs.run(\n"
        "    'agent-pty',\n"
        "    'pty-job',\n"
        "    [sys.executable, child_py, ready_f, count_f],\n"
        "    directory=slot_dir,\n"
        "    mem_fn=lambda: MemoryReading(32 * hjs.GIB, 64 * hjs.GIB),\n"
        "    boot_fn=lambda: HostBoot('linux', boot_id='pty-boot'),\n"
        "    isolate_session=(mode == 'isolated'),\n"
        ")\n"
        "raise SystemExit(rc)\n",
        encoding="utf-8",
    )

    master_fd, slave_fd = pty.openpty()
    try:
        slave_name = os.ttyname(slave_fd)
        attrs = termios.tcgetattr(slave_fd)
        attrs[3] |= termios.ISIG
        attrs[3] &= ~termios.ECHO
        attrs[6][termios.VINTR] = b"\x03"
        termios.tcsetattr(slave_fd, termios.TCSANOW, attrs)

        env = dict(os.environ)
        src_root = str(Path(hjs.__file__).resolve().parent.parent)
        env["PYTHONPATH"] = src_root + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")

        proc = subprocess.Popen(
            [
                sys.executable,
                str(launcher_script),
                slave_name,
                mode,
                str(slot_dir),
                str(child_script),
                str(ready_file),
                str(count_file),
            ],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
            env=env,
        )
        # Keep parent's slave_fd open through readiness (and until finally) so Linux does not
        # raise premature EIO on master_fd before the child opens the slave or in redirected_stdio mode.
        deadline = time.monotonic() + 10.0
        while not ready_file.exists() and proc.poll() is None and time.monotonic() < deadline:
            # Drain any master output so the PTY never blocks.
            rlist, _, _ = select.select([master_fd], [], [], 0.02)
            if rlist:
                try:
                    os.read(master_fd, 4096)
                except OSError as exc:
                    if exc.errno == errno.EIO and proc.poll() is None:
                        time.sleep(0.02)
                        continue
                    break
        assert ready_file.exists(), f"child never signaled readiness in mode={mode}"

        os.write(master_fd, b"\x03")

        wait_deadline = time.monotonic() + 10.0
        while proc.poll() is None and time.monotonic() < wait_deadline:
            rlist, _, _ = select.select([master_fd], [], [], 0.05)
            if rlist:
                try:
                    os.read(master_fd, 4096)
                except OSError:
                    break

        rc = proc.wait(timeout=5.0)
        assert rc == 0
        assert count_file.exists()
        assert int(count_file.read_text(encoding="utf-8").strip()) == 1
        assert not (slot_dir / hjs.LOCK_NAME).exists()
    finally:
        if slave_fd >= 0:
            os.close(slave_fd)
        os.close(master_fd)


def test_recovery_commands_always_include_dir_literal_quoting_and_option_separator(tmp_path, monkeypatch, capsys):
    """Recovery commands must always include effective --dir (even when HEAVY_SLOT_DIR matches),
    quote shell-sensitive operands literally (no $ expansion), and put -- before release positionals."""
    import shlex
    from heavy_job_slot import _state

    state_dir = tmp_path / "dir with $HOME and 'quote'"
    state_dir.mkdir()
    monkeypatch.setenv(hjs.ENV_DIR, str(state_dir))

    # 1. Even with HEAVY_SLOT_DIR pointing at state_dir, recovery commands still include --dir <resolved>.
    agent = "-agent$USER'1"
    lease = "-lease$ID"
    rel_cmd = _state.format_cli_command("release", agent, lease, folder=state_dir)
    resolved_dir = str(state_dir.resolve())
    assert "--dir" in rel_cmd
    if os.name == "nt":
        assert resolved_dir.replace("'", "''") in rel_cmd
    else:
        assert resolved_dir in shlex.split(rel_cmd)
    assert " -- " in rel_cmd
    # No double-quoted $-expansion vulnerability:
    assert f'"{agent}"' not in rel_cmd
    assert f'"{resolved_dir}"' not in rel_cmd

    # 2. POSIX mode quoting round-trips literally via shlex.split and parses cleanly through argparse.
    monkeypatch.setattr(_state.os, "name", "posix")
    posix_rel = _state.format_cli_command("release", agent, lease, folder=state_dir)
    assert posix_rel.startswith("heavy-slot release --dir ")
    assert " -- " in posix_rel
    tokens = shlex.split(posix_rel)
    assert tokens[0] == "heavy-slot"
    parsed = hjs.build_parser().parse_args(tokens[1:])
    assert parsed.cmd == "release"
    assert parsed.dir == resolved_dir
    assert parsed.agent == agent
    assert parsed.lease_id_pos == lease

    # 3. Windows mode quoting uses single-quoted PowerShell literals (no $ expansion, '' for ').
    monkeypatch.setattr(_state.os, "name", "nt")
    win_rel = _state.format_cli_command("release", agent, lease, folder=state_dir)
    expected_dir_q = "'" + resolved_dir.replace("'", "''") + "'"
    expected_agent_q = "'" + agent.replace("'", "''") + "'"
    expected_lease_q = "'" + lease.replace("'", "''") + "'"
    assert win_rel == f"heavy-slot release --dir {expected_dir_q} -- {expected_agent_q} {expected_lease_q}"

    # 4. repair-queue and run() stderr recovery also preserve --dir when HEAVY_SLOT_DIR matches.
    monkeypatch.undo()
    monkeypatch.setenv(hjs.ENV_DIR, str(state_dir))
    (state_dir / hjs.WAITERS_NAME).write_bytes(b"{bad")
    acq_bad = hjs.acquire("agent-a", "build", directory=state_dir, now=T0, mem_fn=mem_bytes(32 * hjs.GIB), boot_fn=lambda: BOOT_LINUX_1)
    assert acq_bad.code == hjs.EXIT_CANNOT_CHECK == 77
    assert "heavy-slot repair-queue --dir " in acq_bad.message
    (state_dir / hjs.WAITERS_NAME).unlink()

    class QuickChild:
        pid = 63001

        def wait(self):
            return 0

    rc = hjs.run(
        agent,
        "build",
        ["fake-cmd"],
        directory=state_dir,
        now=T0,
        mem_fn=mem_bytes(32 * hjs.GIB),
        identity_fn=lambda _p: ProcInfo("alive", 1000.0),
        boot_fn=lambda: BOOT_LINUX_1,
        popen_fn=lambda _argv: QuickChild(),
    )
    assert rc == 0
    err = capsys.readouterr().err
    assert "heavy-slot release --dir " in err
    assert " -- " in err


def test_ambiguous_launch_reservation_stays_held_on_timeout_and_missing_boot_id_and_drain_agrees_with_status(
    tmp_path,
):
    """An orphaned launch reservation whose child is unrecorded must stay HELD past launch_timeout_minutes
    even if BootId is transiently missing (never double-admitting a job); timeout only warns with the exact
    lease-based recovery command, and drain/status agree using the same in-lock monotonic deadline."""
    from heavy_job_slot import _state

    (tmp_path / hjs.MAX_NAME).write_text("1", encoding="utf-8")
    boot_match = HostBoot("windows", boot_id="win-boot-9", uptime_seconds=100.0)
    boot_missing_id = HostBoot("windows", boot_id=None, uptime_seconds=460.0)
    boot_match_later = HostBoot("windows", boot_id="win-boot-9", uptime_seconds=520.0)
    boot_rebooted = HostBoot("windows", boot_id="win-boot-10", uptime_seconds=15.0)

    r1 = hjs.acquire(
        "agent-a",
        "build",
        directory=tmp_path,
        pid=1001,
        pid_started=1000.0,
        launching=True,
        now=T0,
        mono_fn=lambda: 100.0,
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({1001: ProcInfo("alive", 1000.0)}),
        boot_fn=lambda: boot_match,
    )
    assert r1.code == 0 and r1.lease_id
    expected_release_cmd = _state.format_cli_command("release", "agent-a", r1.lease_id, folder=tmp_path)

    # 1. Wall time jumps +10 min while monotonic time only moved +20s (< 5 min) and BootId is missing:
    # drain and status must agree the seat is held (not drained) and timeout is not yet exceeded.
    boot_wall_jump = HostBoot("windows", boot_id=None, uptime_seconds=120.0)
    st_wall = hjs.status(
        directory=tmp_path,
        now=_m(10),
        mono_fn=lambda: 120.0,
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({1001: ProcInfo("gone")}),
        boot_fn=lambda: boot_wall_jump,
    )
    dr_wall = hjs.drain(
        "maintenance",
        directory=tmp_path,
        now=_m(10),
        mono_fn=lambda: 120.0,
        identity_fn=ident_map({1001: ProcInfo("gone")}),
        boot_fn=lambda: boot_wall_jump,
    )
    assert st_wall["seats"][0]["state"] == "held"
    assert st_wall["seats_in_use"] == 1
    assert dr_wall.code == 0
    assert "1 seat(s) still in use" in dr_wall.message
    assert "(drained)" not in dr_wall.message
    assert not any("exceeded" in w.lower() for w in st_wall["warnings"])
    assert hjs.resume(directory=tmp_path).code == 0

    # 2. Past launch_timeout_minutes (+6 min monotonic) with BootId transiently missing:
    # seat MUST stay held (no second admission), warning prints exact lease-based recovery command.
    st_past = hjs.status(
        directory=tmp_path,
        now=_m(6),
        mono_fn=lambda: 460.0,
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({1001: ProcInfo("gone")}),
        boot_fn=lambda: boot_missing_id,
    )
    assert st_past["seats"][0]["state"] == "held"
    assert st_past["seats_in_use"] == 1
    assert any(expected_release_cmd in w and "5-minute" in w for w in st_past["warnings"])

    blocked = hjs.acquire(
        "agent-b",
        "deploy",
        directory=tmp_path,
        now=_m(6),
        mono_fn=lambda: 460.0,
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({1001: ProcInfo("gone")}),
        boot_fn=lambda: boot_missing_id,
    )
    assert blocked.code == hjs.EXIT_WAIT_BUSY == 75
    assert expected_release_cmd in blocked.message

    # drain also still agrees 1 seat is held past the timeout.
    dr_past = hjs.drain(
        "maintenance",
        directory=tmp_path,
        now=_m(6),
        mono_fn=lambda: 460.0,
        identity_fn=ident_map({1001: ProcInfo("gone")}),
        boot_fn=lambda: boot_missing_id,
    )
    assert dr_past.code == 0 and "1 seat(s) still in use" in dr_past.message and "(drained)" not in dr_past.message
    assert hjs.resume(directory=tmp_path).code == 0

    # 3. BootId returns on next sample -> still held consistently.
    blocked_again = hjs.acquire(
        "agent-b",
        "deploy",
        directory=tmp_path,
        now=_m(7),
        mono_fn=lambda: 520.0,
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({1001: ProcInfo("gone")}),
        boot_fn=lambda: boot_match_later,
    )
    assert blocked_again.code == hjs.EXIT_WAIT_BUSY == 75

    # 4. Positive reboot evidence frees the seat cleanly.
    after_reboot = hjs.acquire(
        "agent-b",
        "deploy",
        directory=tmp_path,
        now=_m(8),
        mono_fn=lambda: 15.0,
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({1001: ProcInfo("gone")}),
        boot_fn=lambda: boot_rebooted,
    )
    assert after_reboot.code == 0 and after_reboot.lease_id


def test_unknown_wrapper_identity_launch_stays_held_and_prints_release_command_past_threshold(tmp_path):
    """Finding 2: an orphaned launch reservation with persistently unknown wrapper identity stays held
    (never auto-freed) and, past the launch warning threshold, prints the lease-based release command
    and plain-word safety condition in both status and the same-agent refusal."""
    from heavy_job_slot import _state

    (tmp_path / hjs.MAX_NAME).write_text("1", encoding="utf-8")
    r1 = hjs.acquire(
        "agent-a",
        "build",
        directory=tmp_path,
        pid=1001,
        pid_started=1000.0,
        launching=True,
        now=T0,
        mono_fn=lambda: 100.0,
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({1001: ProcInfo("alive", 1000.0)}),
        boot_fn=lambda: BOOT_LINUX_1,
    )
    assert r1.code == 0 and r1.lease_id
    expected_release_cmd = _state.format_cli_command("release", "agent-a", r1.lease_id, folder=tmp_path)
    unknown_ident = ident_map({1001: ProcInfo("unknown", detail="permission denied")})

    # Before the 5-minute warning threshold (+2 min): held, warns unverifiable, no premature release command.
    st_before = hjs.status(
        directory=tmp_path,
        now=_m(2),
        mono_fn=lambda: 220.0,
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=unknown_ident,
        boot_fn=lambda: BOOT_LINUX_1,
    )
    assert st_before["seats"][0]["state"] == "held"
    assert st_before["seats_in_use"] == 1
    assert not any(expected_release_cmd in w for w in st_before["warnings"])

    # Past the 5-minute warning threshold (+6 min): still held (never auto-free), status prints the
    # lease-based release command with the plain-word condition (wrapper and job both stopped).
    st_past = hjs.status(
        directory=tmp_path,
        now=_m(6),
        mono_fn=lambda: 460.0,
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=unknown_ident,
        boot_fn=lambda: BOOT_LINUX_1,
    )
    assert st_past["seats"][0]["state"] == "held"
    assert st_past["seats_in_use"] == 1
    rendered = hjs.format_status(st_past)
    assert expected_release_cmd in rendered
    assert "wrapper" in rendered.lower() and "job" in rendered.lower() and "stopped" in rendered.lower()

    # Same-agent refusal also keeps the seat held and prints the lease-based release command + condition.
    same_agent = hjs.acquire(
        "agent-a",
        "retry-build",
        directory=tmp_path,
        now=_m(6),
        mono_fn=lambda: 460.0,
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=unknown_ident,
        boot_fn=lambda: BOOT_LINUX_1,
    )
    assert same_agent.code == hjs.EXIT_WAIT_BUSY == 75
    assert expected_release_cmd in same_agent.message
    assert "wrapper" in same_agent.message.lower() and "job" in same_agent.message.lower() and "stopped" in same_agent.message.lower()

    # Another agent is still refused (never auto-freed / double-admitted) and also sees the release command.
    other_agent = hjs.acquire(
        "agent-b",
        "deploy",
        directory=tmp_path,
        now=_m(6),
        mono_fn=lambda: 460.0,
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=unknown_ident,
        boot_fn=lambda: BOOT_LINUX_1,
    )
    assert other_agent.code == hjs.EXIT_WAIT_BUSY == 75
    assert expected_release_cmd in other_agent.message

    # Same-agent refusal also includes the release command when wrapper is confirmed gone.
    same_agent_gone = hjs.acquire(
        "agent-a",
        "retry-build",
        directory=tmp_path,
        now=_m(6),
        mono_fn=lambda: 460.0,
        mem_fn=mem_bytes(30 * hjs.GIB),
        identity_fn=ident_map({1001: ProcInfo("gone")}),
        boot_fn=lambda: BOOT_LINUX_1,
    )
    assert same_agent_gone.code == hjs.EXIT_WAIT_BUSY == 75
    assert expected_release_cmd in same_agent_gone.message

    # Manual lease-based release frees the seat cleanly once the operator verifies both stopped.
    rel = hjs.release("agent-a", lease_id=r1.lease_id, directory=tmp_path)
    assert rel.code == 0
    assert not (tmp_path / hjs.LOCK_NAME).exists()




