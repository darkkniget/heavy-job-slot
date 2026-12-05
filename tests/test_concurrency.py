"""Real cross-process concurrency tests using the native OS mutex and short fake jobs."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
from pathlib import Path

import heavy_job_slot as hjs

SRC_DIR = str(Path(__file__).resolve().parents[1] / "src")


def _child_env() -> dict[str, str]:
    env = dict(os.environ)
    env["PYTHONPATH"] = SRC_DIR
    return env


def test_real_cross_process_acquire_release_race(tmp_path):
    """Spawn 6 real Python processes racing on acquire/release/status against the same state dir.

    Uses a fake memory floor of 0 GiB via HEAVY_SLOT_MIN_FREE_GIB / HEAVY_SLOT_SECOND_SEAT_MIN_FREE_GIB
    so the race tests mutual exclusion regardless of current workstation free RAM.
    """
    slot_dir = tmp_path / "race-slot"
    log_dir = tmp_path / "logs"
    log_dir.mkdir()

    worker_script = """
import json, os, sys, time
from pathlib import Path
import heavy_job_slot as hjs

slot_dir = Path(sys.argv[1])
agent = sys.argv[2]
out_file = Path(sys.argv[3])
events = []

for attempt in range(8):
    res = hjs.acquire(agent, f"job-{attempt}", directory=slot_dir, pid=os.getpid())
    if res.code == hjs.EXIT_OK:
        assert res.lease_id is not None and res.seat in (1, 2)
        st = hjs.status(directory=slot_dir)
        # Invariant: never more than 2 seats held, never duplicate agents across seats.
        held_agents = [
            s["holder"]["agent"].casefold()
            for s in st["seats"]
            if s["state"] == "held" and isinstance(s["holder"], dict)
        ]
        assert len(held_agents) <= 2, st
        assert len(held_agents) == len(set(held_agents)), st
        events.append({"event": "acquired", "seat": res.seat, "lease_id": res.lease_id})
        time.sleep(0.05)
        rel = hjs.release(agent, res.lease_id, directory=slot_dir)
        assert rel.code == hjs.EXIT_OK, rel
        events.append({"event": "released", "lease_id": res.lease_id})
        break
    assert res.code in (hjs.EXIT_WAIT_BUSY, hjs.EXIT_WAIT_MEMORY), res
    time.sleep(0.03)

out_file.write_text(json.dumps({"agent": agent, "events": events}), encoding="utf-8")
"""

    env = _child_env()
    env["HEAVY_SLOT_MIN_FREE_GIB"] = "0"
    env["HEAVY_SLOT_SECOND_SEAT_MIN_FREE_GIB"] = "0"

    procs = []
    # 4 distinct agents + 2 duplicate-agent contenders (agent-0 twice) to verify one-seat-per-agent under race.
    agents = ["agent-0", "agent-0", "agent-1", "agent-2", "agent-3", "agent-4"]
    for idx, agent in enumerate(agents):
        out_path = log_dir / f"worker-{idx}.json"
        p = subprocess.Popen(
            [sys.executable, "-c", worker_script, str(slot_dir), agent, str(out_path)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        procs.append((idx, p, out_path))

    # Concurrently poll status while the race is running to ensure no torn/corrupt reads or PermissionErrors.
    stop_flag = threading.Event()
    status_errors: list[str] = []

    def poll_status():
        while not stop_flag.is_set():
            try:
                info = hjs.status(directory=slot_dir)
                if info["state"] == "corrupt":
                    status_errors.append(f"Unexpected corrupt status: {info}")
            except Exception as exc:  # pragma: no cover
                status_errors.append(f"Status raised: {exc!r}")

    poller = threading.Thread(target=poll_status, daemon=True)
    poller.start()

    try:
        for idx, p, _out in procs:
            out, err = p.communicate(timeout=30)
            assert p.returncode == 0, f"worker-{idx} failed (rc={p.returncode}): stdout={out} stderr={err}"
    finally:
        stop_flag.set()
        poller.join(timeout=5)

    assert status_errors == []

    # Collect lease IDs: at least several workers acquired, every lease ID was unique, and final slot is completely free.
    lease_ids = []
    for _idx, _p, out_path in procs:
        data = json.loads(out_path.read_text(encoding="utf-8"))
        for ev in data["events"]:
            if ev["event"] == "acquired":
                lease_ids.append(ev["lease_id"])
    assert len(lease_ids) >= 2
    assert len(lease_ids) == len(set(lease_ids))

    final = hjs.status(directory=slot_dir)
    assert final["seats_in_use"] == 0
    assert final["state"] == "free"
    assert list(slot_dir.glob("*.tmp")) == []


def test_real_cross_process_run_and_drain(tmp_path):
    """Run two short fake jobs via CLI `run`, drain mid-flight, confirm racing third job gets 75."""
    slot_dir = tmp_path / "run-drain-slot"
    env = _child_env()
    env["HEAVY_SLOT_MIN_FREE_GIB"] = "0"
    env["HEAVY_SLOT_SECOND_SEAT_MIN_FREE_GIB"] = "0"

    marker1 = tmp_path / "job1.started"
    marker2 = tmp_path / "job2.started"

    def fake_job_cmd(marker: Path) -> list[str]:
        code = f"import pathlib, time; pathlib.Path(r'{marker}').write_text('ok'); time.sleep(0.5)"
        return [sys.executable, "-c", code]

    p1 = subprocess.Popen(
        [sys.executable, "-m", "heavy_job_slot", "run", "--dir", str(slot_dir), "agent-a", "fake-1", "--", *fake_job_cmd(marker1)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )
    p2 = subprocess.Popen(
        [sys.executable, "-m", "heavy_job_slot", "run", "--dir", str(slot_dir), "agent-b", "fake-2", "--", *fake_job_cmd(marker2)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )

    try:
        # Wait briefly until both fake jobs have started.
        import time

        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline and not (marker1.exists() and marker2.exists()):
            time.sleep(0.03)
        assert marker1.exists() and marker2.exists()

        # Enable drain while both live jobs are running.
        dr = subprocess.run(
            [sys.executable, "-m", "heavy_job_slot", "drain", "--dir", str(slot_dir), "--reason", "test-drain"],
            capture_output=True,
            text=True,
            env=env,
            timeout=15,
            check=False,
        )
        assert dr.returncode == 0, dr.stderr

        # A third job racing during drain MUST get exit 75 and never start.
        p3 = subprocess.run(
            [sys.executable, "-m", "heavy_job_slot", "acquire", "--dir", str(slot_dir), "agent-c", "fake-3"],
            capture_output=True,
            text=True,
            env=env,
            timeout=15,
            check=False,
        )
        assert p3.returncode == hjs.EXIT_WAIT_BUSY == 75
        assert "draining" in p3.stderr.lower()
    finally:
        out1, err1 = p1.communicate(timeout=20)
        out2, err2 = p2.communicate(timeout=20)

    assert p1.returncode == 0, (out1, err1)
    assert p2.returncode == 0, (out2, err2)

    # After both jobs finish, status must report drained=True and seats_in_use=0.
    st = subprocess.run(
        [sys.executable, "-m", "heavy_job_slot", "status", "--json", "--dir", str(slot_dir)],
        capture_output=True,
        text=True,
        env=env,
        timeout=15,
        check=False,
    )
    assert st.returncode == 0, st.stderr
    data = json.loads(st.stdout)
    assert data["draining"] is True
    assert data["drained"] is True
    assert data["seats_in_use"] == 0

    # Resume and verify clean state.
    res = subprocess.run(
        [sys.executable, "-m", "heavy_job_slot", "resume", "--dir", str(slot_dir)],
        capture_output=True,
        text=True,
        env=env,
        timeout=15,
        check=False,
    )
    assert res.returncode == 0, res.stderr
