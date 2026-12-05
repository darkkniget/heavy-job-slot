"""Two-seat admission, fair queue, and operational cap tests, ported with generic names."""

from __future__ import annotations

import inspect
import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

import heavy_job_slot as hjs
from heavy_job_slot import HostBoot, MemoryReading, ProcInfo

T0 = datetime(2026, 11, 21, 8, 0, tzinfo=timezone.utc)
BOOT = HostBoot("linux", boot_id="boot-two-seat-1")


@pytest.fixture(autouse=True)
def isolated_default_dir(monkeypatch, tmp_path):
    monkeypatch.setenv(hjs.ENV_DIR, str(tmp_path / "default-slot-dir"))


def mem(free_gib: float, total_gib: float = 64.0):
    return lambda: MemoryReading(int(round(free_gib * hjs.GIB)), int(round(total_gib * hjs.GIB)))


def ident(state: str, started: float | None = None):
    return lambda _pid: ProcInfo(state, started, "test")


def ident_by_pid(states: dict[int, tuple[str, float | None]]):
    def fn(pid):
        state, started = states.get(int(pid), ("unknown", None))
        return ProcInfo(state, started, "test")

    return fn


def same_boot() -> HostBoot:
    return BOOT


def _m(n: float) -> datetime:
    return T0 + timedelta(minutes=n)


def seat_path(d: Path, n: int) -> Path:
    return d / hjs.SEAT_NAMES[n - 1]


def write_seat(
    d: Path,
    n: int,
    *,
    agent: str,
    job: str = "e2e",
    age_minutes: float = 10,
    pid: int | None = None,
    pid_started: float | None = None,
    lease_id: str | None = None,
    boot_id: str | None = BOOT.boot_id,
) -> dict:
    acquired = T0 - timedelta(minutes=age_minutes)
    doc = {
        "version": 2,
        "lease_id": lease_id or f"lease-seat-{n}-{agent}",
        "agent": agent,
        "job": job,
        "pid": pid,
        "pid_started": pid_started,
        "child_pid": None,
        "child_pid_started": None,
        "launching": False,
        "boot_id": boot_id,
        "acquired_at": acquired.isoformat(),
        "expires_at": (acquired + timedelta(minutes=90)).isoformat(),
    }
    d.mkdir(parents=True, exist_ok=True)
    seat_path(d, n).write_text(json.dumps(doc), encoding="utf-8")
    return doc


def set_max(d: Path, raw: bytes) -> None:
    d.mkdir(parents=True, exist_ok=True)
    (d / hjs.MAX_NAME).write_bytes(raw)


def holder(d: Path, n: int) -> str | None:
    path = seat_path(d, n)
    return json.loads(path.read_text(encoding="utf-8"))["agent"] if path.exists() else None


def seat_bytes(d: Path, n: int) -> bytes | None:
    path = seat_path(d, n)
    return path.read_bytes() if path.exists() else None


def waiting(d: Path, at: datetime) -> list[str]:
    return [w["agent"] for w in hjs.status(directory=d, now=at, mem_fn=mem(24), boot_fn=same_boot)["waiters"]]


def take(d: Path, agent: str, job: str, at: datetime, free: float = 24, **kw) -> hjs.AcquireResult:
    kw.setdefault("boot_fn", same_boot)
    return hjs.acquire(agent, job, directory=d, now=at, mem_fn=mem(free), **kw)


# --------------------------------------------------------------------------- two seats


def test_two_different_agents_both_get_a_seat_at_24gb(tmp_path):
    r1 = take(tmp_path, "agent-a", "browser-suite", _m(0))
    assert r1.code == 0, r1.message
    r2 = take(tmp_path, "agent-b", "deploy", _m(1))
    assert r2.code == 0, r2.message
    assert r1.lease_id != r2.lease_id
    assert holder(tmp_path, 1) == "agent-a"
    assert holder(tmp_path, 2) == "agent-b"
    assert "next to agent-a (browser-suite)" in r2.message


def test_max_file_1_negative_control_second_agent_waits(tmp_path):
    set_max(tmp_path, b"1")
    assert take(tmp_path, "agent-a", "browser-suite", _m(0)).code == 0
    res = take(tmp_path, "agent-b", "deploy", _m(1))
    assert res.code == 75, res.message
    assert not seat_path(tmp_path, 2).exists()


def test_second_seat_refused_at_18gb_with_plain_reason(tmp_path):
    assert take(tmp_path, "agent-a", "suite", _m(0)).code == 0
    res = take(tmp_path, "agent-b", "deploy", _m(1), free=18)
    assert res.code == hjs.EXIT_WAIT_BUSY == 75
    assert "20 GiB" in res.message and "18.0" in res.message and "You are in line" in res.message
    assert not seat_path(tmp_path, 2).exists()
    assert waiting(tmp_path, _m(2)) == ["agent-b"]


@pytest.mark.parametrize(("free", "expected"), [(20.0, 0), (19.9, 75)])
def test_second_seat_floor_is_at_or_above_20gb(tmp_path, free, expected):
    assert take(tmp_path, "agent-a", "suite", _m(0)).code == 0
    res = take(tmp_path, "agent-b", "deploy", _m(1), free=free)
    assert res.code == expected, res.message
    assert seat_path(tmp_path, 2).exists() is (expected == 0)


@pytest.mark.parametrize(("free", "expected"), [(7.9, 76), (8.0, 0)])
def test_first_seat_still_needs_only_8gb(tmp_path, free, expected):
    res = take(tmp_path, "agent-a", "suite", _m(0), free=free)
    assert res.code == expected, res.message
    if expected == 76:
        assert "7.9 GiB" in res.message and "8 GiB" in res.message
        assert not seat_path(tmp_path, 1).exists()
    else:
        assert holder(tmp_path, 1) == "agent-a"


def test_one_agent_never_holds_two_seats(tmp_path):
    assert take(tmp_path, "agent-a", "suite-1", _m(0), free=40).code == 0
    res = take(tmp_path, "AGENT-A", "suite-2", _m(1), free=40)
    assert res.code == 75
    assert "already hold" in res.message
    assert "You are in line" not in res.message
    assert not seat_path(tmp_path, 2).exists()
    assert "agent-a" not in waiting(tmp_path, _m(2))


def test_third_agent_waits_and_both_seats_are_untouched(tmp_path):
    assert take(tmp_path, "agent-a", "suite", _m(0), free=40).code == 0
    assert take(tmp_path, "agent-b", "deploy", _m(1), free=40).code == 0
    before = (seat_bytes(tmp_path, 1), seat_bytes(tmp_path, 2))
    res = take(tmp_path, "agent-c", "build", _m(2), free=40)
    assert res.code == 75
    assert res.message.startswith("Both heavy-job seats are in use: agent-a (suite) since ")
    assert "agent-b (deploy)" in res.message and "You are in line" in res.message
    assert "agent-c" in waiting(tmp_path, _m(3))
    assert (seat_bytes(tmp_path, 1), seat_bytes(tmp_path, 2)) == before


def test_longest_waiter_gets_the_next_free_seat(tmp_path):
    r1 = take(tmp_path, "agent-a", "suite", _m(0))
    assert r1.code == 0 and r1.lease_id
    assert take(tmp_path, "agent-b", "deploy", _m(1)).code == 0
    assert take(tmp_path, "agent-c", "build", _m(5)).code == 75
    assert take(tmp_path, "agent-d", "tests", _m(6)).code == 75
    assert hjs.release("agent-a", r1.lease_id, directory=tmp_path).code == 0

    res = take(tmp_path, "agent-d", "tests", _m(7))
    assert res.code == 75
    assert "The second heavy-job seat is free, but it is agent-c's turn" in res.message
    assert not seat_path(tmp_path, 1).exists()

    res2 = take(tmp_path, "agent-c", "build", _m(8))
    assert res2.code == 0, res2.message
    assert holder(tmp_path, 1) == "agent-c" and holder(tmp_path, 2) == "agent-b"


def test_without_anyone_ahead_in_line_the_asker_gets_the_free_seat(tmp_path):
    r1 = take(tmp_path, "agent-a", "suite", _m(0))
    assert r1.code == 0 and r1.lease_id
    assert take(tmp_path, "agent-b", "deploy", _m(1)).code == 0
    assert take(tmp_path, "agent-d", "tests", _m(6)).code == 75
    assert hjs.release("agent-a", r1.lease_id, directory=tmp_path).code == 0
    res = take(tmp_path, "agent-d", "tests", _m(7))
    assert res.code == 0, res.message
    assert holder(tmp_path, 1) == "agent-d"


def _waiters_file(d: Path, agent: str, job: str) -> None:
    row = {
        "agent": agent,
        "job": job,
        "seq": 1,
        "since": _m(-20).isoformat(timespec="microseconds"),
        "last_seen": _m(-1).isoformat(timespec="microseconds"),
    }
    doc = {"version": 2, "next_seq": 2, "boot_id": BOOT.boot_id, "waiters": {agent.casefold(): row}}
    (d / hjs.WAITERS_NAME).write_text(json.dumps(doc), encoding="utf-8")


def test_a_waiter_that_already_holds_a_seat_does_not_block(tmp_path):
    write_seat(tmp_path, 1, agent="agent-a", job="suite", age_minutes=10)
    _waiters_file(tmp_path, "agent-a", "suite")
    res = take(tmp_path, "agent-b", "deploy", T0)
    assert res.code == 0, res.message
    assert holder(tmp_path, 2) == "agent-b"


def test_a_waiter_that_holds_no_seat_still_goes_first(tmp_path):
    write_seat(tmp_path, 1, agent="agent-d", job="tests", age_minutes=10)
    _waiters_file(tmp_path, "agent-a", "suite")
    res = take(tmp_path, "agent-b", "deploy", T0)
    assert res.code == 75 and "agent-a's turn" in res.message
    assert not seat_path(tmp_path, 2).exists()


# --------------------------------------------------------------------------- release / run


def test_release_frees_only_the_callers_seat(tmp_path):
    r1 = take(tmp_path, "agent-a", "suite", _m(0))
    r2 = take(tmp_path, "agent-b", "deploy", _m(1))
    assert r1.code == 0 and r1.lease_id
    assert r2.code == 0 and r2.lease_id

    seat1 = seat_bytes(tmp_path, 1)
    rel = hjs.release("agent-b", r2.lease_id, directory=tmp_path)
    assert rel.code == 0
    assert rel.message == "Your heavy-job seat is free again. agent-a (suite) still has the other seat."
    assert not seat_path(tmp_path, 2).exists()
    assert seat_bytes(tmp_path, 1) == seat1

    r2b = take(tmp_path, "agent-b", "deploy", _m(2))
    assert r2b.code == 0 and r2b.lease_id
    before = (seat_bytes(tmp_path, 1), seat_bytes(tmp_path, 2))
    wrong = hjs.release("agent-c", r2b.lease_id, directory=tmp_path)
    assert wrong.code == hjs.EXIT_NOT_HOLDER == 1
    assert "agent-a and agent-b" in wrong.message and "Nothing changed" in wrong.message
    assert (seat_bytes(tmp_path, 1), seat_bytes(tmp_path, 2)) == before

    rel1 = hjs.release("agent-a", r1.lease_id, directory=tmp_path)
    assert rel1.code == 0
    assert rel1.message == "Your heavy-job seat is free again. agent-b (deploy) still has the other seat."
    assert not seat_path(tmp_path, 1).exists() and seat_path(tmp_path, 2).exists()
    assert hjs.release("agent-b", r2b.lease_id, directory=tmp_path) == hjs.ActionResult(
        0, "The heavy-job slot is free again."
    )
    assert hjs.release("agent-b", r2b.lease_id, directory=tmp_path) == hjs.ActionResult(
        0, "The heavy-job slot was already free."
    )


def test_run_takes_seat_2_and_gives_it_back(tmp_path):
    write_seat(tmp_path, 1, agent="agent-a", job="suite", age_minutes=10)
    seat1 = seat_bytes(tmp_path, 1)
    marker = tmp_path / "seen.json"
    script = (
        "import json, os, time, pathlib\n"
        f"src = pathlib.Path(r'{seat_path(tmp_path, 2)}')\n"
        f"dst = pathlib.Path(r'{marker}')\n"
        "deadline = time.monotonic() + 5\n"
        "data = {}\n"
        "while time.monotonic() < deadline:\n"
        "  try:\n"
        "    data = json.loads(src.read_text(encoding='utf-8'))\n"
        "    if data.get('child_pid') == os.getpid() and not data.get('launching'): break\n"
        "  except Exception: pass\n"
        "  time.sleep(0.02)\n"
        "dst.write_text(json.dumps(data), encoding='utf-8')\n"
    )
    code = hjs.run(
        "agent-b",
        "deploy",
        [sys.executable, "-c", script],
        directory=tmp_path,
        now=T0,
        mem_fn=mem(24),
        boot_fn=same_boot,
    )
    assert code == 0
    seen = json.loads(marker.read_text(encoding="utf-8"))
    assert seen["pid"] == os.getpid() and seen["agent"] == "agent-b"
    assert isinstance(seen["child_pid"], int) and seen["child_pid"] > 0
    assert not seat_path(tmp_path, 2).exists()
    assert seat_bytes(tmp_path, 1) == seat1


# --------------------------------------------------------------------------- stale seats


@pytest.mark.parametrize("how", ["expired-timer-only", "gone"])
def test_stale_seat_2_taken_over_without_touching_live_seat_1(tmp_path, how):
    write_seat(tmp_path, 1, agent="agent-a", job="suite", age_minutes=10, pid=4242, pid_started=1000.0)
    if how == "expired-timer-only":
        write_seat(tmp_path, 2, agent="agent-b", job="deploy", age_minutes=91, pid=None, pid_started=None)
        states = {4242: ("alive", 1000.0)}
    else:
        write_seat(tmp_path, 2, agent="agent-b", job="deploy", age_minutes=10, pid=5151, pid_started=2000.0)
        states = {4242: ("alive", 1000.0), 5151: ("gone", None)}
    seat1 = seat_bytes(tmp_path, 1)
    res = take(tmp_path, "agent-c", "build", T0, identity_fn=ident_by_pid(states))
    assert res.code == 0, res.message
    assert "(the old holder had finished)" in res.message and "next to agent-a (suite)" in res.message
    assert holder(tmp_path, 2) == "agent-c"
    assert seat_bytes(tmp_path, 1) == seat1


def test_unknown_seat_2_stays_held_and_a_third_agent_waits(tmp_path):
    write_seat(tmp_path, 1, agent="agent-a", job="suite", age_minutes=10, pid=4242, pid_started=1000.0)
    write_seat(tmp_path, 2, agent="agent-b", job="deploy", age_minutes=10, pid=5151, pid_started=2000.0)
    before = (seat_bytes(tmp_path, 1), seat_bytes(tmp_path, 2))
    states = {4242: ("alive", 1000.0), 5151: ("unknown", None)}
    res = take(tmp_path, "agent-c", "build", T0, identity_fn=ident_by_pid(states))
    assert res.code == 75 and "Both heavy-job seats" in res.message
    assert (seat_bytes(tmp_path, 1), seat_bytes(tmp_path, 2)) == before


# --------------------------------------------------------------------------- heavy-slot.max


@pytest.mark.parametrize(
    ("raw", "expected", "why_part"),
    [
        (None, 2, "the default"),
        (b"0", 0, "heavy-slot.max says 0"),
        (b"2", 2, "heavy-slot.max says 2"),
        (b"1\r\n", 1, "heavy-slot.max says 1"),
        ("1\r\n".encode("utf-16"), 1, "heavy-slot.max says 1"),
        (b"3", 1, "not 0, 1, or 2"),
        (b"abc", 1, "not 0, 1, or 2"),
        (b"", 1, "not 0, 1, or 2"),
    ],
    ids=["missing", "0-drain", "2", "1-crlf", "1-utf16-bom", "3", "abc", "empty"],
)
def test_read_max(tmp_path, raw, expected, why_part):
    if raw is not None:
        set_max(tmp_path, raw)
    value, why = hjs.read_max(tmp_path)
    assert value == expected
    assert why_part in why
    if raw is None:
        assert why == "the default"


def test_read_max_unreadable_file_fails_closed_to_1(tmp_path):
    (tmp_path / hjs.MAX_NAME).mkdir()
    value, why = hjs.read_max(tmp_path)
    assert value == 1
    assert "failing closed" in why


def test_switch_to_1_while_two_run_touches_no_running_seat(tmp_path):
    r1 = take(tmp_path, "agent-a", "suite", _m(0))
    assert r1.code == 0 and r1.lease_id
    assert take(tmp_path, "agent-b", "deploy", _m(1)).code == 0
    before = (seat_bytes(tmp_path, 1), seat_bytes(tmp_path, 2))
    set_max(tmp_path, b"1")
    assert take(tmp_path, "agent-c", "build", _m(2), free=40).code == 75
    assert (seat_bytes(tmp_path, 1), seat_bytes(tmp_path, 2)) == before
    assert hjs.release("agent-a", r1.lease_id, directory=tmp_path).code == 0
    res = take(tmp_path, "agent-c", "build", _m(3), free=40)
    assert res.code == 75 and "agent-b" in res.message
    assert take(tmp_path, "agent-a", "suite-2", _m(4), free=40).code == 75
    assert not seat_path(tmp_path, 1).exists()


# --------------------------------------------------------------------------- status / help / API


def test_status_shows_each_seat_the_line_memory_and_the_maximum(tmp_path):
    assert take(tmp_path, "agent-a", "suite", _m(0)).code == 0
    assert take(tmp_path, "agent-b", "deploy", _m(1)).code == 0
    assert take(tmp_path, "agent-c", "build", _m(2)).code == 75
    info = hjs.status(directory=tmp_path, now=_m(12), mem_fn=mem(20, 64), boot_fn=same_boot)
    assert info["max_holders"] == 2 and info["seats_in_use"] == 2
    assert info["second_seat_min_free_gb"] == 20.0
    seats = info["seats"]
    assert len(seats) == 2
    assert (seats[0]["holder"]["agent"], seats[0]["holder"]["job"], seats[0]["age_minutes"]) == ("agent-a", "suite", 12)
    assert (seats[1]["holder"]["agent"], seats[1]["holder"]["job"], seats[1]["age_minutes"]) == (
        "agent-b",
        "deploy",
        11,
    )
    assert info["state"] == "held" and info["holder"]["agent"] == "agent-a"
    json.dumps(info)
    text = hjs.format_status(info)
    for part in (
        "Seat 1:",
        "Seat 2:",
        "agent-a",
        "agent-b",
        "At most 2",
        "20 GiB",
        "In line: agent-c",
        "Free memory: 20.0 of 64.0 GiB.",
    ):
        assert part in text, (part, text)


def test_status_text_shows_an_invalid_max_and_max_1(tmp_path):
    set_max(tmp_path, b"abc")
    text = hjs.format_status(hjs.status(directory=tmp_path, now=T0, mem_fn=mem(20, 64), boot_fn=same_boot))
    assert "not 0, 1, or 2" in text and "At most 1" in text
    set_max(tmp_path, b"1")
    text = hjs.format_status(hjs.status(directory=tmp_path, now=T0, mem_fn=mem(20, 64), boot_fn=same_boot))
    assert "At most 1" in text and "Seat 2: closed" in text
    assert "The heavy-job slot is free." in text


def test_help_lists_exit_codes_the_20gib_floor_and_the_max_file(capsys):
    with pytest.raises(SystemExit) as exc:
        hjs.main(["--help"])
    assert exc.value.code == 0
    out = capsys.readouterr().out
    for code in ("0 ", "1 ", "2 ", "75", "76", "77"):
        assert code in out
    assert "20 GiB" in out and "heavy-slot.max" in out and "drain" in out


def test_public_api_signatures():
    acq_params = inspect.signature(hjs.acquire).parameters
    assert list(acq_params)[:2] == ["agent", "job"]
    for name in ("pid", "pid_started", "directory"):
        assert acq_params[name].kind is inspect.Parameter.KEYWORD_ONLY
    rel_params = inspect.signature(hjs.release).parameters
    assert list(rel_params)[:2] == ["agent", "lease_id"]
    assert callable(hjs.memory_status) and callable(hjs.top_processes)
    assert callable(hjs.drain) and callable(hjs.resume)
