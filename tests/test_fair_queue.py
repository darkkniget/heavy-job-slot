"""Fair-queue tests: monotonic seq ordering, clock jumps both ways, and low/unreadable memory retention."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

import heavy_job_slot as hjs
from heavy_job_slot import HostBoot, MemoryReading

T0 = datetime(2026, 12, 2, 12, 0, 0, tzinfo=timezone.utc)
BOOT = HostBoot("linux", boot_id="boot-queue-1")


@pytest.fixture(autouse=True)
def isolated_default_dir(monkeypatch, tmp_path):
    monkeypatch.setenv(hjs.ENV_DIR, str(tmp_path / "isolated-default"))


def mem(free_gib: float, total_gib: float = 64.0):
    return lambda: MemoryReading(int(round(free_gib * hjs.GIB)), int(round(total_gib * hjs.GIB)))


def same_boot() -> HostBoot:
    return BOOT


def test_same_second_waiters_in_reverse_alphabetical_order_keep_fifo(tmp_path):
    (tmp_path / hjs.MAX_NAME).write_text("1", encoding="utf-8")
    r_hold = hjs.acquire("holder", "suite", directory=tmp_path, now=T0, mem_fn=mem(32), boot_fn=same_boot)
    assert r_hold.code == 0 and r_hold.lease_id

    # Three waiters arrive at the exact same timestamp in reverse alphabetical order.
    for name in ("zebra", "middle", "alpha"):
        res = hjs.acquire(name, "job", directory=tmp_path, now=T0, mem_fn=mem(32), boot_fn=same_boot)
        assert res.code == 75

    info = hjs.status(directory=tmp_path, now=T0, mem_fn=mem(32), boot_fn=same_boot)
    assert [w["agent"] for w in info["waiters"]] == ["zebra", "middle", "alpha"]
    assert [w["seq"] for w in info["waiters"]] == [1, 2, 3]

    assert hjs.release("holder", r_hold.lease_id, directory=tmp_path).code == 0

    # alpha and middle must yield to zebra.
    assert hjs.acquire("alpha", "job", directory=tmp_path, now=T0, mem_fn=mem(32), boot_fn=same_boot).code == 75
    assert hjs.acquire("middle", "job", directory=tmp_path, now=T0, mem_fn=mem(32), boot_fn=same_boot).code == 75
    r_z = hjs.acquire("zebra", "job", directory=tmp_path, now=T0, mem_fn=mem(32), boot_fn=same_boot)
    assert r_z.code == 0 and r_z.lease_id
    assert hjs.release("zebra", r_z.lease_id, directory=tmp_path).code == 0

    # alpha must yield to middle next.
    assert hjs.acquire("alpha", "job", directory=tmp_path, now=T0, mem_fn=mem(32), boot_fn=same_boot).code == 75
    r_m = hjs.acquire("middle", "job", directory=tmp_path, now=T0, mem_fn=mem(32), boot_fn=same_boot)
    assert r_m.code == 0 and r_m.lease_id
    assert hjs.release("middle", r_m.lease_id, directory=tmp_path).code == 0

    # Finally alpha takes the seat.
    assert hjs.acquire("alpha", "job", directory=tmp_path, now=T0, mem_fn=mem(32), boot_fn=same_boot).code == 0


def test_clock_jump_forward_does_not_expire_live_waiter(tmp_path):
    """Wall clock jumps +2 hours while monotonic time advances only +2 minutes -> waiter stays alive."""
    (tmp_path / hjs.MAX_NAME).write_text("1", encoding="utf-8")
    clock_mono = {"t": 1000.0}
    mono_fn = lambda: clock_mono["t"]

    r1 = hjs.acquire("agent-a", "build", directory=tmp_path, now=T0, mono_fn=mono_fn, mem_fn=mem(32), boot_fn=same_boot)
    assert r1.code == 0 and r1.lease_id

    clock_mono["t"] = 1060.0  # +1 min monotonic
    assert hjs.acquire(
        "agent-b", "e2e", directory=tmp_path, now=T0 + timedelta(minutes=1), mono_fn=mono_fn, mem_fn=mem(32), boot_fn=same_boot
    ).code == 75

    assert hjs.release("agent-a", r1.lease_id, directory=tmp_path).code == 0

    # Wall clock jumps forward +2 hours, but monotonic only advanced +1 minute.
    jumped_wall = T0 + timedelta(hours=2, minutes=2)
    clock_mono["t"] = 1120.0
    # Newcomer agent-c must NOT jump ahead of agent-b!
    res_c = hjs.acquire(
        "agent-c", "deploy", directory=tmp_path, now=jumped_wall, mono_fn=mono_fn, mem_fn=mem(32), boot_fn=same_boot
    )
    assert res_c.code == 75 and "agent-b's turn" in res_c.message

    # agent-b gets the seat.
    res_b = hjs.acquire(
        "agent-b", "e2e", directory=tmp_path, now=jumped_wall, mono_fn=mono_fn, mem_fn=mem(32), boot_fn=same_boot
    )
    assert res_b.code == 0


def test_clock_jump_backward_cannot_reorder_or_stick_abandoned_waiter(tmp_path):
    """Wall clock jumps -2 hours: new arrival cannot cut ahead, and abandoned waiter still expires on monotonic TTL."""
    (tmp_path / hjs.MAX_NAME).write_text("1", encoding="utf-8")
    clock_mono = {"t": 5000.0}
    mono_fn = lambda: clock_mono["t"]

    r1 = hjs.acquire("agent-a", "build", directory=tmp_path, now=T0, mono_fn=mono_fn, mem_fn=mem(32), boot_fn=same_boot)
    assert r1.code == 0 and r1.lease_id

    # agent-b joins at T0 + 1m (mono=5060).
    clock_mono["t"] = 5060.0
    assert hjs.acquire(
        "agent-b", "e2e", directory=tmp_path, now=T0 + timedelta(minutes=1), mono_fn=mono_fn, mem_fn=mem(32), boot_fn=same_boot
    ).code == 75

    # Wall clock jumps BACKWARD 2 hours; agent-c joins at T0 - 2h (mono=5120).
    backward_wall = T0 - timedelta(hours=2)
    clock_mono["t"] = 5120.0
    assert hjs.acquire(
        "agent-c", "deploy", directory=tmp_path, now=backward_wall, mono_fn=mono_fn, mem_fn=mem(32), boot_fn=same_boot
    ).code == 75

    # Order MUST remain [agent-b, agent-c] despite agent-c having an earlier wall timestamp!
    info = hjs.status(directory=tmp_path, now=backward_wall, mono_fn=mono_fn, mem_fn=mem(32), boot_fn=same_boot)
    assert [w["agent"] for w in info["waiters"]] == ["agent-b", "agent-c"]

    # agent-a releases; agent-b stops polling; 16 monotonic minutes pass while wall clock is still behind T0.
    assert hjs.release("agent-a", r1.lease_id, directory=tmp_path).code == 0
    clock_mono["t"] = 5060.0 + 16 * 60.0  # >15 min since agent-b, only 15 min since agent-c? refresh agent-c earlier:
    # Let agent-c poll at +10 min (still blocked by agent-b), then at +16 min (agent-b expired!).
    clock_mono["t"] = 5060.0 + 10 * 60.0
    assert hjs.acquire(
        "agent-c", "deploy", directory=tmp_path, now=backward_wall + timedelta(minutes=10), mono_fn=mono_fn, mem_fn=mem(32), boot_fn=same_boot
    ).code == 75

    clock_mono["t"] = 5060.0 + 16 * 60.0
    res_c = hjs.acquire(
        "agent-c", "deploy", directory=tmp_path, now=backward_wall + timedelta(minutes=16), mono_fn=mono_fn, mem_fn=mem(32), boot_fn=same_boot
    )
    assert res_c.code == 0, res_c.message


def test_low_memory_and_unreadable_memory_waiter_keeps_its_place(tmp_path):
    """Waiter polling through >15 minutes of <8 GiB and unreadable memory keeps its queue position."""
    (tmp_path / hjs.MAX_NAME).write_text("1", encoding="utf-8")
    r1 = hjs.acquire("agent-a", "build", directory=tmp_path, now=T0, mem_fn=mem(24), boot_fn=same_boot)
    assert r1.code == 0 and r1.lease_id

    # T+1: agent-b joins queue while memory is 15 GiB.
    assert hjs.acquire("agent-b", "e2e", directory=tmp_path, now=T0 + timedelta(minutes=1), mem_fn=mem(15), boot_fn=same_boot).code == 75

    # T+6, T+12: memory drops to 6 GiB (<8 GiB) -> exit 76, MUST refresh last_seen.
    for mins in (6, 12):
        res = hjs.acquire("agent-b", "e2e", directory=tmp_path, now=T0 + timedelta(minutes=mins), mem_fn=mem(6), boot_fn=same_boot)
        assert res.code == hjs.EXIT_WAIT_MEMORY == 76

    # T+18: memory briefly unreadable -> exit 77, MUST also refresh last_seen.
    res_unreadable = hjs.acquire("agent-b", "e2e", directory=tmp_path, now=T0 + timedelta(minutes=18), mem_fn=lambda: None, boot_fn=same_boot)
    assert res_unreadable.code == hjs.EXIT_CANNOT_CHECK == 77

    # T+22 (>15 min since initial enqueue, but refreshed at T+18): agent-a releases and memory recovers to 28 GiB.
    assert hjs.release("agent-a", r1.lease_id, directory=tmp_path).code == 0

    # Newly arriving agent-c MUST yield to agent-b!
    res_c = hjs.acquire("agent-c", "deploy", directory=tmp_path, now=T0 + timedelta(minutes=22), mem_fn=mem(28), boot_fn=same_boot)
    assert res_c.code == 75 and "agent-b's turn" in res_c.message

    # agent-b gets the seat cleanly.
    res_b = hjs.acquire("agent-b", "e2e", directory=tmp_path, now=T0 + timedelta(minutes=23), mem_fn=mem(28), boot_fn=same_boot)
    assert res_b.code == 0, res_b.message


def test_mixed_case_waiter_key_is_casefolded_and_popped(tmp_path):
    doc = {
        "version": 2,
        "next_seq": 2,
        "boot_id": BOOT.boot_id,
        "waiters": {
            "Agent-Mixed": {
                "agent": "Agent-Mixed",
                "job": "build",
                "seq": 1,
                "since": T0.isoformat(),
                "last_seen": T0.isoformat(),
            }
        },
    }
    (tmp_path / hjs.WAITERS_NAME).write_text(json.dumps(doc), encoding="utf-8")
    res = hjs.acquire("agent-mixed", "build", directory=tmp_path, now=T0 + timedelta(minutes=1), mem_fn=mem(32), boot_fn=same_boot)
    assert res.code == 0
    assert not (tmp_path / hjs.WAITERS_NAME).exists()


@pytest.mark.parametrize(
    "raw",
    [
        b"\xff\xfe\x80\x81",
        b'{"version": 2, "waiters":',
        json.dumps({"version": 2, "next_seq": 2, "waiters": []}).encode("utf-8"),
        json.dumps({"version": 2, "next_seq": 0, "waiters": {}}).encode("utf-8"),
        json.dumps(
            {
                "version": 2,
                "next_seq": 3,
                "boot_id": BOOT.boot_id,
                "waiters": {
                    "agent-b": {
                        "agent": "agent-b",
                        "job": "e2e",
                        "seq": "bad",
                        "since": T0.isoformat(),
                        "last_seen": T0.isoformat(),
                    }
                },
            }
        ).encode("utf-8"),
        json.dumps(
            {
                "version": 2,
                "next_seq": 1,
                "boot_id": BOOT.boot_id,
                "waiters": {
                    "agent-b": {
                        "agent": "agent-b",
                        "job": "e2e",
                        "seq": 1,
                        "since": T0.isoformat(),
                        "last_seen": T0.isoformat(),
                    }
                },
            }
        ).encode("utf-8"),
        json.dumps(
            {
                "version": 2,
                "next_seq": 5,
                "boot_id": BOOT.boot_id,
                "waiters": {
                    "agent-b": {
                        "agent": "agent-b",
                        "job": "e2e",
                        "seq": 2,
                        "since": T0.isoformat(),
                        "last_seen": T0.isoformat(),
                    },
                    "agent-c": {
                        "agent": "agent-c",
                        "job": "deploy",
                        "seq": 2,
                        "since": T0.isoformat(),
                        "last_seen": T0.isoformat(),
                    },
                },
            }
        ).encode("utf-8"),
        json.dumps(
            {
                "version": 2,
                "next_seq": 3,
                "boot_id": BOOT.boot_id,
                "waiters": {"agent-b": "not-an-object"},
            }
        ).encode("utf-8"),
    ],
    ids=[
        "invalid-utf8",
        "truncated-json",
        "waiters-not-dict",
        "bad-next-seq",
        "bad-row-seq",
        "next-seq-not-greater",
        "duplicate-seq",
        "malformed-row",
    ],
)
def test_corrupt_or_malformed_waiters_fails_closed_and_preserves_file(tmp_path, raw):
    """Unreadable or malformed queue state must never look like an empty queue or admit newcomers."""
    waiters_path = tmp_path / hjs.WAITERS_NAME
    waiters_path.write_bytes(raw)

    res = hjs.acquire("agent-new", "build", directory=tmp_path, now=T0, mem_fn=mem(32), boot_fn=same_boot)
    assert res.code == hjs.EXIT_CANNOT_CHECK == 77
    assert hjs.WAITERS_NAME in res.message
    assert not (tmp_path / hjs.LOCK_NAME).exists()
    # Preserve the malformed file intact for inspection/repair.
    assert waiters_path.read_bytes() == raw

    st = hjs.status(directory=tmp_path, now=T0, mem_fn=mem(32), boot_fn=same_boot)
    assert any(hjs.WAITERS_NAME in w for w in st["warnings"])


def test_backward_clock_step_preserves_new_fifo_request_after_stale_seat(tmp_path, monkeypatch):
    """Reconciliation must match exact consumed waiter identity, never wall-clock age alone."""
    from heavy_job_slot import ProcInfo, core

    (tmp_path / hjs.MAX_NAME).write_text("1", encoding="utf-8")
    clock_mono = {"t": 1000.0}
    mono_fn = lambda: clock_mono["t"]
    pid_states = {4242: ProcInfo("alive", started=1000.0)}

    # 1. agent-a acquires seat 1 at T0, then exits without releasing (seat 1 becomes stale).
    r1 = hjs.acquire(
        "agent-a",
        "job-1",
        directory=tmp_path,
        pid=4242,
        pid_started=1000.0,
        now=T0,
        mono_fn=mono_fn,
        mem_fn=mem(32),
        identity_fn=lambda p: pid_states[p],
        boot_fn=same_boot,
    )
    assert r1.code == 0
    pid_states[4242] = ProcInfo("gone", detail="exited")

    # 2. Wall clock steps BACKWARD 2 hours; agent-a queues a genuinely new job during low memory.
    rolled_back = T0 - timedelta(hours=2)
    clock_mono["t"] = 1060.0
    low = hjs.acquire(
        "agent-a",
        "job-2",
        directory=tmp_path,
        now=rolled_back,
        mono_fn=mono_fn,
        mem_fn=mem(6),
        identity_fn=lambda p: pid_states[p],
        boot_fn=same_boot,
    )
    assert low.code == hjs.EXIT_WAIT_MEMORY == 76

    st = hjs.status(
        directory=tmp_path,
        now=rolled_back,
        mono_fn=mono_fn,
        mem_fn=mem(32),
        identity_fn=lambda p: pid_states[p],
        boot_fn=same_boot,
    )
    assert [w["agent"] for w in st["waiters"]] == ["agent-a"]

    # 3. Memory recovers; newcomer agent-b must NOT prune agent-a's fresh waiter or cut ahead!
    clock_mono["t"] = 1120.0
    newcomer = hjs.acquire(
        "agent-b",
        "other",
        directory=tmp_path,
        now=rolled_back + timedelta(minutes=1),
        mono_fn=mono_fn,
        mem_fn=mem(32),
        identity_fn=lambda p: pid_states[p],
        boot_fn=same_boot,
    )
    assert newcomer.code == hjs.EXIT_WAIT_BUSY == 75
    assert "agent-a's turn" in newcomer.message

    # agent-a takes the seat cleanly.
    r2 = hjs.acquire(
        "agent-a",
        "job-2",
        directory=tmp_path,
        now=rolled_back + timedelta(minutes=2),
        mono_fn=mono_fn,
        mem_fn=mem(32),
        identity_fn=lambda p: pid_states[p],
        boot_fn=same_boot,
    )
    assert r2.code == 0 and r2.lease_id
    assert hjs.release("agent-a", r2.lease_id, directory=tmp_path).code == 0

    # 4. Leftover waiter from a real cleanup failure IS pruned once that lease goes stale.
    real_unlink = core.unlink_retry

    def fail_waiter_unlink(path, *args, **kwargs):
        if path.name == hjs.WAITERS_NAME:
            raise PermissionError("simulated cleanup failure")
        real_unlink(path, *args, **kwargs)

    pid_states[5555] = ProcInfo("alive", started=2000.0)
    monkeypatch.setattr(core, "unlink_retry", fail_waiter_unlink)
    clock_mono["t"] = 1180.0
    r_b = hjs.acquire(
        "agent-b",
        "other",
        directory=tmp_path,
        pid=5555,
        pid_started=2000.0,
        now=rolled_back + timedelta(minutes=3),
        mono_fn=mono_fn,
        mem_fn=mem(32),
        identity_fn=lambda p: pid_states[p],
        boot_fn=same_boot,
    )
    assert r_b.code == 0 and r_b.warning is not None
    assert (tmp_path / hjs.WAITERS_NAME).exists()

    # agent-b crashes without releasing -> its consumed leftover waiter is pruned so agent-c gets the seat.
    monkeypatch.setattr(core, "unlink_retry", real_unlink)
    pid_states[5555] = ProcInfo("gone", detail="crashed")
    clock_mono["t"] = 1240.0
    r_c = hjs.acquire(
        "agent-c",
        "next",
        directory=tmp_path,
        now=rolled_back + timedelta(minutes=4),
        mono_fn=mono_fn,
        mem_fn=mem(32),
        identity_fn=lambda p: pid_states[p],
        boot_fn=same_boot,
    )
    assert r_c.code == 0 and r_c.lease_id


def test_malformed_queue_with_prior_boot_id_fails_closed_before_reboot_discard(tmp_path):
    """Queue schema validation must run BEFORE earlier-boot discard so malformed files are never skipped."""
    waiters_path = tmp_path / hjs.WAITERS_NAME
    raw = json.dumps({"version": 2, "boot_id": "earlier-boot-0", "next_seq": 2, "waiters": []}).encode("utf-8")
    waiters_path.write_bytes(raw)

    res = hjs.acquire("agent-new", "build", directory=tmp_path, now=T0, mem_fn=mem(32), boot_fn=same_boot)
    assert res.code == hjs.EXIT_CANNOT_CHECK == 77
    assert not (tmp_path / hjs.LOCK_NAME).exists()
    assert waiters_path.read_bytes() == raw

    st = hjs.status(directory=tmp_path, now=T0, mem_fn=mem(32), boot_fn=same_boot)
    assert any(hjs.WAITERS_NAME in w for w in st["warnings"])


def test_release_reconciliation_validates_queue_and_preserves_malformed_file(tmp_path, monkeypatch):
    """Release must validate waiters.json before any rewrite, preserving damaged bytes and refusing (77) on malformed reconciliation."""
    from heavy_job_slot import core

    (tmp_path / hjs.MAX_NAME).write_text("1", encoding="utf-8")
    r_hold = hjs.acquire("agent-hold", "job-0", directory=tmp_path, now=T0, mem_fn=mem(32), boot_fn=same_boot)
    assert r_hold.code == 0 and r_hold.lease_id
    # agent-a enters queue, then acquires seat 1 while waiter cleanup fails so consumed_waiter_id is recorded.
    assert hjs.acquire("agent-a", "job-1", directory=tmp_path, now=T0 + timedelta(minutes=1), mem_fn=mem(32), boot_fn=same_boot).code == 75
    assert hjs.release("agent-hold", r_hold.lease_id, directory=tmp_path).code == 0

    real_unlink = core.unlink_retry

    def fail_waiter_unlink(path, *args, **kwargs):
        if path.name == hjs.WAITERS_NAME:
            raise PermissionError("locked")
        real_unlink(path, *args, **kwargs)

    monkeypatch.setattr(core, "unlink_retry", fail_waiter_unlink)
    r_a = hjs.acquire("agent-a", "job-1", directory=tmp_path, now=T0 + timedelta(minutes=2), mem_fn=mem(32), boot_fn=same_boot)
    assert r_a.code == 0 and r_a.lease_id
    monkeypatch.setattr(core, "unlink_retry", real_unlink)

    # Corrupt waiters.json with a malformed row alongside/keyed by the releasing agent.
    waiters_path = tmp_path / hjs.WAITERS_NAME
    damaged = json.dumps(
        {
            "version": 2,
            "next_seq": 4,
            "boot_id": BOOT.boot_id,
            "waiters": {
                "agent-a": {
                    "agent": "agent-a",
                    "job": "job-1",
                    "seq": "bad-seq",
                    "since": T0.isoformat(),
                    "last_seen": T0.isoformat(),
                }
            },
        }
    ).encode("utf-8")
    waiters_path.write_bytes(damaged)

    assert hjs.acquire("agent-b", "job-2", directory=tmp_path, now=T0 + timedelta(minutes=3), mem_fn=mem(32), boot_fn=same_boot).code == 77

    # Release frees the seat, refuses malformed queue reconciliation with 77, and preserves damaged bytes.
    rel = hjs.release("agent-a", r_a.lease_id, directory=tmp_path)
    assert rel.code == hjs.EXIT_CANNOT_CHECK == 77
    assert not (tmp_path / hjs.LOCK_NAME).exists()
    assert waiters_path.read_bytes() == damaged
    # Subsequent acquire still fails closed (77) because the damaged file was preserved.
    assert hjs.acquire("agent-b", "job-2", directory=tmp_path, now=T0 + timedelta(minutes=4), mem_fn=mem(32), boot_fn=same_boot).code == 77


@pytest.mark.parametrize(
    "raw_text",
    [
        '{"version": 2, "next_seq": 3, "boot_id": "boot-queue-1", "waiters": {"agent-b": {"agent": "agent-b", "job": "e2e", "seq": 1, "since": "2026-12-02T12:00:00+00:00", "last_seen": "2026-12-02T12:00:00+00:00", "last_seen_mono": '
        + ("9" * 401)
        + "}}}",
        '{"version": 2, "next_seq": 3, "boot_id": "boot-queue-1", "uptime_seconds": '
        + ("9" * 401)
        + ', "waiters": {}}',
        '{"version": 2, "next_seq": ' + ("9" * 40) + ', "boot_id": "boot-queue-1", "waiters": {}}',
        '{"version": 2, "next_seq": 3, "boot_id": "boot-queue-1", "waiters": {"agent-b": {"agent": "agent-b", "job": "e2e", "seq": 1, "since": "2026-12-02T12:00:00+00:00", "last_seen": "2026-12-02T12:00:00+00:00", "last_seen_mono": -5}}}',
    ],
    ids=["401-digit-last-seen-mono", "401-digit-uptime", "huge-next-seq", "negative-last-seen-mono"],
)
def test_queue_numeric_overflow_and_out_of_bounds_fail_closed_without_traceback(tmp_path, raw_text):
    """Huge or out-of-bounds numeric fields in waiters.json must fail closed (77) instead of raising OverflowError."""
    waiters_path = tmp_path / hjs.WAITERS_NAME
    waiters_path.write_text(raw_text, encoding="utf-8")

    res = hjs.acquire("agent-new", "build", directory=tmp_path, now=T0, mem_fn=mem(32), boot_fn=same_boot)
    assert res.code == hjs.EXIT_CANNOT_CHECK == 77
    assert waiters_path.read_text(encoding="utf-8") == raw_text

    st = hjs.status(directory=tmp_path, now=T0, mem_fn=mem(32), boot_fn=same_boot)
    assert any(hjs.WAITERS_NAME in w for w in st["warnings"])


def test_repair_queue_backs_up_damaged_file_and_refusals_name_exact_command(tmp_path, capsys):
    """Damaged queue refusals and status surface blockage and name exact `heavy-slot repair-queue` command with --dir;
    `heavy-slot repair-queue` backs up damaged bytes with a timestamp and resets to an empty queue."""
    waiters_path = tmp_path / hjs.WAITERS_NAME
    damaged = b'{"version": 2, "waiters":'
    waiters_path.write_bytes(damaged)

    from heavy_job_slot import _state

    expected_cmd = _state.format_cli_command("repair-queue", folder=tmp_path)

    # 1. acquire refusal names exact recovery command including --dir.
    res = hjs.acquire("agent-a", "build", directory=tmp_path, now=T0, mem_fn=mem(32), boot_fn=same_boot)
    assert res.code == hjs.EXIT_CANNOT_CHECK == 77
    assert expected_cmd in res.message

    # 2. status surfaces admission blockage (does NOT lead with "slot is free") and names exact command.
    st = hjs.status(directory=tmp_path, now=T0, mem_fn=mem(32), boot_fn=same_boot)
    assert st["waiters_corrupt"] is True
    assert any(expected_cmd in w for w in st["warnings"])
    rendered = hjs.format_status(st)
    assert not rendered.startswith("The heavy-job slot is free.")
    assert "blocked" in rendered.splitlines()[0].lower()

    # 3. `heavy-slot repair-queue --dir ...` backs up the damaged bytes next to it and resets queue.
    rc = hjs.main(["repair-queue", "--dir", str(tmp_path)])
    assert rc == 0
    out = capsys.readouterr().out
    assert "fifo" in out.lower()
    assert not waiters_path.exists()
    backups = list(tmp_path.glob(f"{hjs.WAITERS_NAME}.corrupt-*.bak"))
    assert len(backups) == 1
    assert backups[0].read_bytes() == damaged

    # 4. Admissions succeed again after repair-queue.
    ok = hjs.acquire("agent-a", "build", directory=tmp_path, now=T0, mem_fn=mem(32), boot_fn=same_boot)
    assert ok.code == 0 and ok.lease_id

    # 5. repair-queue on a healthy queue preserves live waiters untouched.
    (tmp_path / hjs.MAX_NAME).write_text("1", encoding="utf-8")
    assert hjs.acquire("agent-b", "e2e", directory=tmp_path, now=T0, mem_fn=mem(32), boot_fn=same_boot).code == 75
    healthy_bytes = waiters_path.read_bytes()
    assert hjs.repair_queue(directory=tmp_path, now=T0).code == 0
    assert waiters_path.read_bytes() == healthy_bytes


def test_repair_queue_transient_read_error_returns_77_without_resetting_and_syncs_parent_dir(tmp_path, monkeypatch):
    """Queue repair reads bytes once under the mutex: a transient I/O error returns 77 and changes nothing,
    and a real backup fsyncs the parent directory before unlinking the damaged queue."""
    from heavy_job_slot import _state, core

    waiters_path = tmp_path / hjs.WAITERS_NAME
    valid_doc = {
        "version": 2,
        "next_seq": 2,
        "boot_id": "boot-queue-1",
        "waiters": {
            "agent-b": {
                "agent": "agent-b",
                "job": "e2e",
                "seq": 1,
                "waiter_id": "w-valid-1",
                "since": T0.isoformat(),
                "last_seen": T0.isoformat(),
            }
        },
    }
    valid_bytes = (json.dumps(valid_doc, indent=2) + "\n").encode("utf-8")
    waiters_path.write_bytes(valid_bytes)

    # 1. Transient I/O error on first read (even if a second read would succeed) -> 77, no backup, no unlink.
    real_read_bytes = _state.read_bytes_retry
    calls = {"count": 0}

    def flaky_read(path, *args, **kwargs):
        if Path(path) == waiters_path:
            calls["count"] += 1
            if calls["count"] == 1:
                raise PermissionError("simulated transient sharing violation")
        return real_read_bytes(path, *args, **kwargs)

    monkeypatch.setattr(_state, "read_bytes_retry", flaky_read)
    monkeypatch.setattr(core, "read_bytes_retry", flaky_read)

    res = hjs.repair_queue(directory=tmp_path, now=T0)
    assert res.code == hjs.EXIT_CANNOT_CHECK == 77
    assert calls["count"] == 1
    assert waiters_path.read_bytes() == valid_bytes
    assert list(tmp_path.glob(f"{hjs.WAITERS_NAME}.corrupt-*.bak")) == []

    # Restore normal read and verify parent-dir fsync happens AFTER backup replace and BEFORE unlink.
    monkeypatch.setattr(_state, "read_bytes_retry", real_read_bytes)
    monkeypatch.setattr(core, "read_bytes_retry", real_read_bytes)

    damaged = b'{"version": 2, "waiters": [broken'
    waiters_path.write_bytes(damaged)

    events: list[str] = []
    real_fsync = core._fsync_parent_dir
    real_unlink = core.unlink_retry

    def tracked_fsync(directory):
        backups = list(tmp_path.glob(f"{hjs.WAITERS_NAME}.corrupt-*.bak"))
        if backups and waiters_path.exists():
            events.append("fsync_after_backup_before_unlink")
        else:
            events.append("fsync_other")
        return real_fsync(directory)

    def tracked_unlink(path, *args, **kwargs):
        if Path(path) == waiters_path:
            events.append("unlink_waiters")
        return real_unlink(path, *args, **kwargs)

    monkeypatch.setattr(core, "_fsync_parent_dir", tracked_fsync)
    monkeypatch.setattr(core, "unlink_retry", tracked_unlink)

    res2 = hjs.repair_queue(directory=tmp_path, now=T0)
    assert res2.code == hjs.EXIT_OK == 0
    assert not waiters_path.exists()
    backups = list(tmp_path.glob(f"{hjs.WAITERS_NAME}.corrupt-*.bak"))
    assert len(backups) == 1 and backups[0].read_bytes() == damaged
    assert "fsync_after_backup_before_unlink" in events
    assert "unlink_waiters" in events
    assert events.index("fsync_after_backup_before_unlink") < events.index("unlink_waiters")


def test_sequence_allocation_at_max_seq_compacts_fifo_preserves_identity_and_passes_reader(tmp_path):
    """A valid persisted queue with next_seq == MAX_SEQ must compact live seqs in FIFO order under the lock
    before allocating, preserve both waiter_id and legacy sequence-based reconciliation identity, and write
    a queue that passes validation on all subsequent reads."""
    from heavy_job_slot import core

    max_seq = core.MAX_SEQ
    (tmp_path / hjs.MAX_NAME).write_text("1", encoding="utf-8")

    # agent-a holds seat 1 with a legacy seat record (consumed_waiter_seq only, no consumed_waiter_id).
    r1 = hjs.acquire("agent-a", "build", directory=tmp_path, now=T0, mem_fn=mem(32), boot_fn=same_boot)
    assert r1.code == 0 and r1.lease_id
    lock_path = tmp_path / hjs.LOCK_NAME
    seat_doc = json.loads(lock_path.read_text(encoding="utf-8"))
    seat_doc["consumed_waiter_seq"] = max_seq - 1
    seat_doc["consumed_waiter_since"] = T0.isoformat()
    seat_doc.pop("consumed_waiter_id", None)
    lock_path.write_text(json.dumps(seat_doc), encoding="utf-8")

    # Persisted queue sits right at next_seq == MAX_SEQ:
    # - agent-b (with waiter_id) is first in line at MAX_SEQ - 2
    # - agent-a (legacy leftover without waiter_id) is at MAX_SEQ - 1
    waiters_path = tmp_path / hjs.WAITERS_NAME
    boundary_doc = {
        "version": 2,
        "next_seq": max_seq,
        "boot_id": BOOT.boot_id,
        "waiters": {
            "agent-b": {
                "agent": "agent-b",
                "job": "e2e",
                "seq": max_seq - 2,
                "waiter_id": "wid-agent-b",
                "since": T0.isoformat(),
                "last_seen": T0.isoformat(),
            },
            "agent-a": {
                "agent": "agent-a",
                "job": "build",
                "seq": max_seq - 1,
                "since": T0.isoformat(),
                "last_seen": T0.isoformat(),
            },
        },
    }
    waiters_path.write_text(json.dumps(boundary_doc), encoding="utf-8")

    # Sanity: boundary_doc is accepted by the reader before allocation.
    _v, _n, pre_err = core._validate_waiters_doc(boundary_doc)
    assert pre_err is None

    # Newcomer agent-c arrives while seat is busy -> must compact before allocating and NOT corrupt waiters.json.
    res_c = hjs.acquire(
        "agent-c", "deploy", directory=tmp_path, now=T0 + timedelta(minutes=1), mem_fn=mem(32), boot_fn=same_boot
    )
    assert res_c.code == hjs.EXIT_WAIT_BUSY == 75

    # Written queue MUST pass _validate_waiters_doc and status() (never 77!).
    stored = json.loads(waiters_path.read_text(encoding="utf-8"))
    validated, stored_next, err = core._validate_waiters_doc(stored)
    assert err is None
    assert stored_next <= max_seq
    assert stored["waiters"]["agent-b"]["waiter_id"] == "wid-agent-b"
    assert stored["waiters"]["agent-b"]["seq"] < stored["waiters"]["agent-a"]["seq"] < stored["waiters"]["agent-c"]["seq"]

    st = hjs.status(directory=tmp_path, now=T0 + timedelta(minutes=2), mem_fn=mem(32), boot_fn=same_boot)
    assert st["waiters_corrupt"] is False
    assert [w["agent"] for w in st["waiters"]] == ["agent-b", "agent-a", "agent-c"]

    # Releasing agent-a must still reconcile its legacy leftover waiter even after seq compaction!
    rel = hjs.release("agent-a", r1.lease_id, directory=tmp_path)
    assert rel.code == hjs.EXIT_OK == 0
    after_rel = json.loads(waiters_path.read_text(encoding="utf-8"))
    assert "agent-a" not in after_rel["waiters"]
    assert "agent-b" in after_rel["waiters"] and "agent-c" in after_rel["waiters"]

    # Open gate: agent-c must yield to agent-b (FIFO order preserved), and agent-b gets the seat.
    yield_c = hjs.acquire(
        "agent-c", "deploy", directory=tmp_path, now=T0 + timedelta(minutes=3), mem_fn=mem(32), boot_fn=same_boot
    )
    assert yield_c.code == hjs.EXIT_WAIT_BUSY == 75
    assert "agent-b's turn" in yield_c.message

    win_b = hjs.acquire(
        "agent-b", "e2e", directory=tmp_path, now=T0 + timedelta(minutes=4), mem_fn=mem(32), boot_fn=same_boot
    )
    assert win_b.code == hjs.EXIT_OK == 0

    # Also check empty-waiters boundary doc with next_seq == MAX_SEQ.
    empty_dir = tmp_path / "empty-boundary"
    empty_dir.mkdir()
    (empty_dir / hjs.WAITERS_NAME).write_text(
        json.dumps({"version": 2, "next_seq": max_seq, "boot_id": BOOT.boot_id, "waiters": {}}),
        encoding="utf-8",
    )
    res_low = hjs.acquire("agent-x", "job", directory=empty_dir, now=T0, mem_fn=mem(4), boot_fn=same_boot)
    assert res_low.code == hjs.EXIT_WAIT_MEMORY == 76
    stored_empty = json.loads((empty_dir / hjs.WAITERS_NAME).read_text(encoding="utf-8"))
    _, _, empty_err = core._validate_waiters_doc(stored_empty)
    assert empty_err is None
    assert stored_empty["next_seq"] == 2
    assert stored_empty["waiters"]["agent-x"]["seq"] == 1





