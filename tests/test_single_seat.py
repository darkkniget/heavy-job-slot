"""Single-seat tests (max=1 and invalid-max fail-closed), ported with generic names."""

from __future__ import annotations

import contextlib
import json
import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

import heavy_job_slot as hjs
from heavy_job_slot import HostBoot, MemoryReading, ProcInfo, cli

T0 = datetime(2026, 11, 20, 18, 0, tzinfo=timezone.utc)
BOOT = HostBoot("linux", boot_id="boot-test-1")


@pytest.fixture(autouse=True, params=["1", "not a number"], ids=["max-file-1", "max-file-invalid-is-1"])
def one_holder_max_file(request, tmp_path, monkeypatch):
    """Force single-seat mode in tmp_path and isolate default dir from any real user state."""
    monkeypatch.setenv(hjs.ENV_DIR, str(tmp_path / "isolated-default"))
    (tmp_path / hjs.MAX_NAME).write_text(request.param, encoding="utf-8")


def mem(free_gib: float, total_gib: float = 64.0):
    return lambda: MemoryReading(int(round(free_gib * hjs.GIB)), int(round(total_gib * hjs.GIB)))


def no_mem():
    return None


def ident(state: str, started: float | None = None):
    return lambda _pid: ProcInfo(state, started, "test")


def same_boot() -> HostBoot:
    return BOOT


@contextlib.contextmanager
def busy_mutex(_path, timeout):
    raise TimeoutError("busy")
    yield  # pragma: no cover


def lock_file(d: Path) -> Path:
    return d / hjs.LOCK_NAME


def write_lock(
    d: Path,
    *,
    agent: str = "agent-a",
    job: str = "e2e",
    age_minutes: float = 10,
    pid: int | None = None,
    pid_started: float | None = None,
    lease_id: str = "lease-seed-1",
    boot_id: str | None = BOOT.boot_id,
) -> dict:
    acquired = T0 - timedelta(minutes=age_minutes)
    doc = {
        "version": 2,
        "lease_id": lease_id,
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
    lock_file(d).write_text(json.dumps(doc), encoding="utf-8")
    return doc


def _m(n: float) -> datetime:
    return T0 + timedelta(minutes=n)


# --------------------------------------------------------------------------- memory


def test_memory_status_converts_bytes_to_gb():
    assert hjs.memory_status(lambda: (10 * hjs.GIB, 64 * hjs.GIB)) == (10.0, 64.0)


@pytest.mark.parametrize(
    "reader",
    [
        lambda: None,
        lambda: (_ for _ in ()).throw(OSError("no")),
        lambda: "garbage",
        lambda: (1, 0),
        lambda: (100, 50),
        lambda: (-1, 64 * hjs.GIB),
        lambda: (True, 64 * hjs.GIB),
    ],
)
def test_memory_status_none_when_unreadable(reader):
    assert hjs.memory_status(reader) is None


@pytest.mark.skipif(sys.platform != "win32", reason="Windows host smoke test")
def test_memory_status_real_windows_smoke():
    result = hjs.memory_status()
    assert isinstance(result, tuple) and result[1] > 1


# --------------------------------------------------------------------------- top_processes


TASKLIST_CSV = (
    '"browser.exe","100","Console","1","1,048,576 K"\n'
    '"browser.exe","101","Console","1","2,097,152 K"\n'
    '"vm-host","200","Services","0","8,388,608 K"\n'
    '"node.exe","300","Console","1","524,288 K"\n'
    '"python.exe","400","Console","1","10,240 K"\n'
    '"editor.exe","500","Console","1","1,024,000 K"\n'
    '"tiny.exe","600","Console","1","1,024 K"\n'
)


def fake_run(stdout="", rc=0, exc=None):
    def runner(argv, timeout=None):
        if exc is not None:
            raise exc
        return subprocess.CompletedProcess(argv, rc, stdout=stdout, stderr="")

    return runner


@pytest.mark.skipif(sys.platform != "win32", reason="Windows tasklist CSV format")
def test_top_processes_groups_and_sorts():
    top = hjs.top_processes(5, run_fn=fake_run(TASKLIST_CSV))
    assert [t[0] for t in top] == ["vm-host", "browser.exe", "editor.exe", "node.exe", "python.exe"]
    assert top[0] == ("vm-host", 8.0, 1)
    assert top[1] == ("browser.exe", 3.0, 2)
    assert len(top) == 5


@pytest.mark.parametrize(
    "runner",
    [
        fake_run("this is not csv at all"),
        fake_run(TASKLIST_CSV, rc=1),
        fake_run(TASKLIST_CSV, rc=None),
        fake_run(exc=OSError("missing")),
        fake_run(exc=subprocess.TimeoutExpired("tasklist", 20)),
    ],
)
def test_top_processes_empty_on_failure(runner):
    assert hjs.top_processes(5, run_fn=runner) == []


# --------------------------------------------------------------------------- acquire


def test_acquire_free_slot_writes_lock_and_returns_lease_id(tmp_path):
    res = hjs.acquire("agent-a", "e2e", directory=tmp_path, now=T0, mem_fn=mem(10), boot_fn=same_boot)
    assert res.code == 0, res.message
    assert res.lease_id and res.seat == 1
    doc = json.loads(lock_file(tmp_path).read_text(encoding="utf-8"))
    assert doc["agent"] == "agent-a" and doc["job"] == "e2e"
    assert doc["lease_id"] == res.lease_id
    assert datetime.fromisoformat(doc["expires_at"]) - datetime.fromisoformat(doc["acquired_at"]) == timedelta(
        minutes=90
    )


def test_acquire_refused_under_8gb_and_no_lock(tmp_path):
    res = hjs.acquire("agent-a", "e2e", directory=tmp_path, now=T0, mem_fn=mem(7.9), boot_fn=same_boot)
    assert res.code == hjs.EXIT_WAIT_MEMORY == 76
    assert "7.9" in res.message
    assert res.lease_id is None
    assert not lock_file(tmp_path).exists()


def test_acquire_refused_when_memory_unreadable(tmp_path):
    res = hjs.acquire("agent-a", "e2e", directory=tmp_path, now=T0, mem_fn=no_mem, boot_fn=same_boot)
    assert res.code == hjs.EXIT_CANNOT_CHECK == 77
    assert res.lease_id is None
    assert not lock_file(tmp_path).exists()


def test_second_acquire_waits_and_lock_unchanged(tmp_path):
    first = hjs.acquire("agent-a", "e2e", directory=tmp_path, now=T0, mem_fn=mem(10), boot_fn=same_boot)
    assert first.code == 0
    before = lock_file(tmp_path).read_text(encoding="utf-8")
    res = hjs.acquire(
        "agent-b", "deploy", directory=tmp_path, now=T0 + timedelta(minutes=5), mem_fn=mem(20), boot_fn=same_boot
    )
    assert res.code == hjs.EXIT_WAIT_BUSY == 75
    assert "agent-a" in res.message and "You are in line" in res.message
    assert lock_file(tmp_path).read_text(encoding="utf-8") == before


# --------------------------------------------------------------------------- fair turns


def test_longest_waiter_goes_next_and_the_last_holder_yields(tmp_path):
    r1 = hjs.acquire("agent-a", "suite-1", directory=tmp_path, now=_m(0), mem_fn=mem(20), boot_fn=same_boot)
    assert r1.code == 0 and r1.lease_id
    assert hjs.acquire("agent-b", "deploy", directory=tmp_path, now=_m(5), mem_fn=mem(20), boot_fn=same_boot).code == 75
    assert hjs.release("agent-a", r1.lease_id, directory=tmp_path).code == 0

    res = hjs.acquire("agent-a", "suite-2", directory=tmp_path, now=_m(6), mem_fn=mem(20), boot_fn=same_boot)
    assert res.code == 75 and "agent-b's turn" in res.message
    assert not lock_file(tmp_path).exists()

    r2 = hjs.acquire("agent-b", "deploy", directory=tmp_path, now=_m(7), mem_fn=mem(20), boot_fn=same_boot)
    assert r2.code == 0 and r2.lease_id
    assert json.loads(lock_file(tmp_path).read_text(encoding="utf-8"))["agent"] == "agent-b"

    assert hjs.release("agent-b", r2.lease_id, directory=tmp_path).code == 0
    assert hjs.acquire("agent-b", "gate", directory=tmp_path, now=_m(8), mem_fn=mem(20), boot_fn=same_boot).code == 75
    assert hjs.acquire("agent-a", "suite-2", directory=tmp_path, now=_m(9), mem_fn=mem(20), boot_fn=same_boot).code == 0


def test_no_waiter_means_the_same_agent_may_take_the_slot_again(tmp_path):
    r1 = hjs.acquire("agent-a", "suite-1", directory=tmp_path, now=_m(0), mem_fn=mem(20), boot_fn=same_boot)
    assert r1.code == 0 and r1.lease_id
    assert hjs.release("agent-a", r1.lease_id, directory=tmp_path).code == 0
    assert hjs.acquire("agent-a", "suite-2", directory=tmp_path, now=_m(1), mem_fn=mem(20), boot_fn=same_boot).code == 0


def test_a_waiter_that_stops_asking_is_forgotten_after_15_minutes(tmp_path):
    r1 = hjs.acquire("agent-a", "suite-1", directory=tmp_path, now=_m(0), mem_fn=mem(20), boot_fn=same_boot)
    assert r1.code == 0 and r1.lease_id
    assert hjs.acquire("agent-b", "deploy", directory=tmp_path, now=_m(1), mem_fn=mem(20), boot_fn=same_boot).code == 75
    assert hjs.release("agent-a", r1.lease_id, directory=tmp_path).code == 0
    assert hjs.acquire("agent-a", "suite-2", directory=tmp_path, now=_m(15), mem_fn=mem(20), boot_fn=same_boot).code == 75
    res = hjs.acquire("agent-a", "suite-2", directory=tmp_path, now=_m(17), mem_fn=mem(20), boot_fn=same_boot)
    assert res.code == 0, res.message


def test_a_waiter_that_keeps_asking_keeps_its_place(tmp_path):
    r1 = hjs.acquire("agent-a", "suite-1", directory=tmp_path, now=_m(0), mem_fn=mem(20), boot_fn=same_boot)
    assert r1.code == 0 and r1.lease_id
    for n in (1, 11, 21, 31):
        assert hjs.acquire("agent-b", "deploy", directory=tmp_path, now=_m(n), mem_fn=mem(20), boot_fn=same_boot).code == 75
    assert hjs.release("agent-a", r1.lease_id, directory=tmp_path).code == 0
    assert hjs.acquire("agent-a", "suite-2", directory=tmp_path, now=_m(32), mem_fn=mem(20), boot_fn=same_boot).code == 75
    assert hjs.acquire("agent-b", "deploy", directory=tmp_path, now=_m(33), mem_fn=mem(20), boot_fn=same_boot).code == 0


def test_holder_asking_again_is_not_put_in_line(tmp_path):
    assert hjs.acquire("agent-a", "suite-1", directory=tmp_path, now=_m(0), mem_fn=mem(20), boot_fn=same_boot).code == 0
    res = hjs.acquire("agent-a", "suite-2", directory=tmp_path, now=_m(1), mem_fn=mem(20), boot_fn=same_boot)
    assert res.code == 75
    assert "You are in line" not in res.message
    assert "already hold" in res.message
    assert hjs.status(directory=tmp_path, now=_m(2), mem_fn=mem(20), boot_fn=same_boot)["waiters"] == []


def test_status_lists_the_line_and_corrupt_waiters_file_fails_closed_with_warning(tmp_path):
    r1 = hjs.acquire("agent-a", "suite-1", directory=tmp_path, now=_m(0), mem_fn=mem(20), boot_fn=same_boot)
    assert r1.code == 0 and r1.lease_id
    assert hjs.acquire("agent-b", "deploy", directory=tmp_path, now=_m(1), mem_fn=mem(20), boot_fn=same_boot).code == 75
    info = hjs.status(directory=tmp_path, now=_m(2), mem_fn=mem(20), boot_fn=same_boot)
    assert [w["agent"] for w in info["waiters"]] == ["agent-b"]
    assert "In line: agent-b (deploy" in hjs.format_status(info)
    (tmp_path / hjs.WAITERS_NAME).write_text("{not json", encoding="utf-8")
    corrupt_info = hjs.status(directory=tmp_path, now=_m(3), mem_fn=mem(20), boot_fn=same_boot)
    assert corrupt_info["waiters"] == []
    assert any("Waiters file" in w for w in corrupt_info["warnings"])
    assert hjs.release("agent-a", r1.lease_id, directory=tmp_path).code == 0
    blocked = hjs.acquire("agent-a", "suite-2", directory=tmp_path, now=_m(4), mem_fn=mem(20), boot_fn=same_boot)
    assert blocked.code == hjs.EXIT_CANNOT_CHECK == 77
    assert (tmp_path / hjs.WAITERS_NAME).read_text(encoding="utf-8") == "{not json"


def test_mutex_timeout_is_plain_busy(tmp_path):
    res = hjs.acquire(
        "agent-a", "e2e", directory=tmp_path, now=T0, mem_fn=mem(10), mutex_fn=busy_mutex, boot_fn=same_boot
    )
    assert res.code == 75
    assert res.message == "The heavy-job slot is busy. Try again in a few minutes."
    assert not lock_file(tmp_path).exists()


def test_expired_timer_only_lock_taken_over(tmp_path):
    write_lock(tmp_path, agent="agent-b", age_minutes=91)
    res = hjs.acquire("agent-a", "e2e", directory=tmp_path, now=T0, mem_fn=mem(10), boot_fn=same_boot)
    assert res.code == 0
    assert json.loads(lock_file(tmp_path).read_text(encoding="utf-8"))["agent"] == "agent-a"


def test_89_minute_lock_without_pid_still_held(tmp_path):
    write_lock(tmp_path, agent="agent-b", age_minutes=89)
    res = hjs.acquire("agent-a", "e2e", directory=tmp_path, now=T0, mem_fn=mem(10), boot_fn=same_boot)
    assert res.code == 75
    assert json.loads(lock_file(tmp_path).read_text(encoding="utf-8"))["agent"] == "agent-b"


def test_gone_holder_taken_over(tmp_path):
    write_lock(tmp_path, agent="agent-b", age_minutes=5, pid=4242, pid_started=1000.0)
    res = hjs.acquire(
        "agent-a", "e2e", directory=tmp_path, now=T0, mem_fn=mem(10), identity_fn=ident("gone"), boot_fn=same_boot
    )
    assert res.code == 0
    assert json.loads(lock_file(tmp_path).read_text(encoding="utf-8"))["agent"] == "agent-a"


def test_unknown_holder_not_taken_over(tmp_path):
    write_lock(tmp_path, agent="agent-b", age_minutes=5, pid=4242, pid_started=1000.0)
    res = hjs.acquire(
        "agent-a", "e2e", directory=tmp_path, now=T0, mem_fn=mem(10), identity_fn=ident("unknown"), boot_fn=same_boot
    )
    assert res.code == 75


def test_live_holder_not_taken_over(tmp_path):
    write_lock(tmp_path, agent="agent-b", age_minutes=5, pid=4242, pid_started=1000.0)
    res = hjs.acquire(
        "agent-a", "e2e", directory=tmp_path, now=T0, mem_fn=mem(10), identity_fn=ident("alive", 1000.0), boot_fn=same_boot
    )
    assert res.code == 75


def test_corrupt_lock_fails_closed_even_when_old(tmp_path):
    lock_file(tmp_path).write_text("{not json", encoding="utf-8")
    res = hjs.acquire("agent-a", "e2e", directory=tmp_path, now=T0, mem_fn=mem(10), boot_fn=same_boot)
    assert res.code == hjs.EXIT_CANNOT_CHECK == 77
    old = T0.timestamp() - 91 * 60
    os.utime(lock_file(tmp_path), (old, old))
    res2 = hjs.acquire("agent-a", "e2e", directory=tmp_path, now=T0, mem_fn=mem(10), boot_fn=same_boot)
    assert res2.code == hjs.EXIT_CANNOT_CHECK == 77
    assert lock_file(tmp_path).read_text(encoding="utf-8") == "{not json"


# --------------------------------------------------------------------------- release


def test_release_by_holder_with_lease_id(tmp_path):
    r1 = hjs.acquire("agent-a", "e2e", directory=tmp_path, now=T0, mem_fn=mem(10), boot_fn=same_boot)
    assert r1.code == 0 and r1.lease_id
    assert hjs.release("AGENT-A", r1.lease_id, directory=tmp_path).code == 0
    assert not lock_file(tmp_path).exists()


def test_release_by_other_agent_refused(tmp_path):
    r1 = hjs.acquire("agent-a", "e2e", directory=tmp_path, now=T0, mem_fn=mem(10), boot_fn=same_boot)
    assert r1.code == 0 and r1.lease_id
    res = hjs.release("agent-b", r1.lease_id, directory=tmp_path)
    assert res.code == hjs.EXIT_NOT_HOLDER == 1
    assert "agent-a" in res.message and "Nothing changed" in res.message
    assert lock_file(tmp_path).exists()


def test_release_without_lock_is_ok(tmp_path):
    assert hjs.release("agent-a", "any-lease-id", directory=tmp_path).code == 0


def test_release_mutex_timeout(tmp_path):
    assert hjs.release("agent-a", "any-lease-id", directory=tmp_path, mutex_fn=busy_mutex).code == 75


# --------------------------------------------------------------------------- run


def test_run_returns_child_code_and_releases(tmp_path):
    code = hjs.run(
        "agent-a",
        "e2e",
        [sys.executable, "-c", "import sys; sys.exit(3)"],
        directory=tmp_path,
        mem_fn=mem(10),
    )
    assert code == 3
    assert not lock_file(tmp_path).exists()


def test_run_holds_lock_with_wrapper_and_child_pid_while_child_runs(tmp_path):
    marker = tmp_path / "seen.json"
    script = (
        "import json, os, time, pathlib\n"
        f"src = pathlib.Path(r'{lock_file(tmp_path)}')\n"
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
    assert hjs.run("agent-a", "e2e", [sys.executable, "-c", script], directory=tmp_path, mem_fn=mem(10)) == 0
    seen = json.loads(marker.read_text(encoding="utf-8"))
    assert seen["pid"] == os.getpid()
    assert isinstance(seen["child_pid"], int) and seen["child_pid"] > 0 and seen["child_pid"] != os.getpid()
    assert seen["launching"] is False
    assert seen["agent"] == "agent-a"
    assert not lock_file(tmp_path).exists()


def test_run_low_memory_never_starts_child(tmp_path):
    marker = tmp_path / "started.txt"
    code = hjs.run(
        "agent-a",
        "e2e",
        [sys.executable, "-c", f"open(r'{marker}', 'w').close()"],
        directory=tmp_path,
        mem_fn=mem(5),
    )
    assert code == 76
    assert not marker.exists()
    assert not lock_file(tmp_path).exists()


def test_run_busy_never_starts_child(tmp_path):
    write_lock(tmp_path, agent="agent-b", age_minutes=5)
    marker = tmp_path / "started.txt"
    code = hjs.run(
        "agent-a",
        "e2e",
        [sys.executable, "-c", f"open(r'{marker}', 'w').close()"],
        directory=tmp_path,
        now=T0,
        mem_fn=mem(10),
        boot_fn=same_boot,
    )
    assert code == 75
    assert not marker.exists()
    assert json.loads(lock_file(tmp_path).read_text(encoding="utf-8"))["agent"] == "agent-b"


# --------------------------------------------------------------------------- status / CLI


def test_status_free_and_held(tmp_path):
    info = hjs.status(directory=tmp_path, now=T0, mem_fn=mem(30, 64), boot_fn=same_boot)
    assert info["state"] == "free" and info["free_gb"] == 30.0
    assert "slot is free" in hjs.format_status(info)
    write_lock(tmp_path, agent="agent-b", age_minutes=12)
    info = hjs.status(directory=tmp_path, now=T0, mem_fn=mem(30, 64), boot_fn=same_boot)
    assert info["state"] == "held" and info["age_minutes"] == 12
    assert "agent-b" in hjs.format_status(info)


def test_cli_status_json(tmp_path, capsys):
    assert hjs.main(["status", "--json", "--dir", str(tmp_path)]) == 0
    data = json.loads(capsys.readouterr().out)
    assert data["state"] == "free"


def test_cli_help_lists_exit_codes(capsys):
    with pytest.raises(SystemExit) as exc:
        hjs.main(["--help"])
    assert exc.value.code == 0
    out = capsys.readouterr().out
    for code in ("0 ", "1 ", "2 ", "75", "76", "77"):
        assert code in out


def test_cli_run_strips_double_dash(tmp_path, monkeypatch):
    seen = {}

    def fake_run_fn(agent, job, argv, **kw):
        seen["argv"] = argv
        return 0

    monkeypatch.setattr(cli, "run", fake_run_fn)
    assert hjs.main(["run", "--dir", str(tmp_path), "agent-a", "e2e", "--", "pytest", "-q"]) == 0
    assert seen["argv"] == ["pytest", "-q"]


def test_module_runs_via_python_m(tmp_path):
    env = dict(os.environ)
    env["PYTHONPATH"] = str(Path(__file__).resolve().parents[1] / "src")
    proc = subprocess.run(
        [sys.executable, "-m", "heavy_job_slot", "status", "--dir", str(tmp_path)],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
        stdin=subprocess.DEVNULL,
        env=env,
    )
    assert proc.returncode == 0, proc.stderr
    assert "slot is free" in proc.stdout


def test_source_never_signals_with_os_kill():
    src_dir = Path(__file__).resolve().parents[1] / "src" / "heavy_job_slot"
    for py_file in src_dir.glob("*.py"):
        text = py_file.read_text(encoding="utf-8")
        assert "os.kill(" not in text, py_file
        assert "noqa" not in text, py_file
