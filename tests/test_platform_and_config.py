"""Platform probes (Linux procfs/cgroup v2/boot_id+ticks, Windows commit charge, macOS error),
configuration precedence, and static privacy/safety guards."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

import heavy_job_slot as hjs
from heavy_job_slot import HostBoot, MemoryReading, ProcInfo, SlotConfig, UnsupportedPlatformError
from heavy_job_slot import _platform as plat

T0 = datetime(2026, 12, 2, 12, 0, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def isolated_default_dir(monkeypatch, tmp_path):
    monkeypatch.setenv(hjs.ENV_DIR, str(tmp_path / "isolated-default"))


# --------------------------------------------------------------------------- Linux meminfo & cgroup v2


def test_linux_proc_meminfo_ignores_unrelated_non_integer_lines(tmp_path):
    meminfo = tmp_path / "meminfo"
    meminfo.write_text(
        "MemTotal:       67108864 kB\n"
        "WeirdField:     not_a_number\n"
        "MemFree:        10000000 kB\n"
        "MemAvailable:   33554432 kB\n",
        encoding="utf-8",
    )
    avail, total = plat._proc_meminfo_bytes(meminfo)
    assert avail == 33554432 * 1024 == 32 * hjs.GIB
    assert total == 67108864 * 1024 == 64 * hjs.GIB


def test_linux_cgroup_v2_caps_host_memory(tmp_path):
    meminfo = tmp_path / "meminfo"
    meminfo.write_text(
        "MemTotal:       67108864 kB\n"
        "MemAvailable:   50331648 kB\n",  # 48 GiB host available
        encoding="utf-8",
    )
    cg_root = tmp_path / "cgroup"
    nested = cg_root / "kubepods" / "pod1"
    nested.mkdir(parents=True)
    proc_cg = tmp_path / "self_cgroup"
    proc_cg.write_text("0::/kubepods/pod1\n", encoding="utf-8")

    # Container capped at 4 GiB, 2 GiB current, 512 MiB inactive_file -> conservative raw headroom is 2 GiB (limit - current).
    limit = 4 * hjs.GIB
    current = 2 * hjs.GIB
    inactive_file = 512 * 1024 * 1024
    (nested / "memory.max").write_text(f"{limit}\n", encoding="utf-8")
    (nested / "memory.current").write_text(f"{current}\n", encoding="utf-8")
    (nested / "memory.stat").write_text(f"anon 1000\ninactive_file {inactive_file}\n", encoding="utf-8")

    reading = plat._linux_memory_reading(meminfo, cg_root, proc_cg)
    assert reading.total_bytes == limit
    assert reading.avail_bytes == limit - current
    assert reading.cgroup_limit_bytes == limit
    assert reading.cgroup_avail_bytes == limit - current


def test_linux_cgroup_v2_unlimited_max_falls_back_to_host(tmp_path):
    meminfo = tmp_path / "meminfo"
    meminfo.write_text("MemTotal: 67108864 kB\nMemAvailable: 33554432 kB\n", encoding="utf-8")
    cg_root = tmp_path / "cgroup"
    cg_root.mkdir()
    (cg_root / "memory.max").write_text("max\n", encoding="utf-8")
    (cg_root / "memory.current").write_text("1000\n", encoding="utf-8")
    reading = plat._linux_memory_reading(meminfo, cg_root, tmp_path / "missing_cgroup")
    assert reading.avail_bytes == 32 * hjs.GIB
    assert reading.total_bytes == 64 * hjs.GIB
    assert reading.cgroup_limit_bytes is None


def test_linux_cgroup_v2_walks_parents_leaf_max_parent_4gib(tmp_path):
    """Leaf `max` inside a parent capped at 4 GiB (1 GiB used) must report 3 GiB, not host 32 GiB."""
    meminfo = tmp_path / "meminfo"
    meminfo.write_text("MemTotal: 67108864 kB\nMemAvailable: 33554432 kB\n", encoding="utf-8")

    cg_root = tmp_path / "cg2"
    parent = cg_root / "kubepods"
    leaf = parent / "pod1"
    leaf.mkdir(parents=True)
    proc_cg = tmp_path / "self_cgroup"
    proc_cg.write_text("0::/kubepods/pod1\n", encoding="utf-8")

    # Leaf is unlimited ("max"); parent has a 4 GiB limit with 1 GiB current usage -> 3 GiB headroom.
    (leaf / "memory.max").write_text("max\n", encoding="utf-8")
    (leaf / "memory.current").write_text(f"{512 * 1024 * 1024}\n", encoding="utf-8")
    (parent / "memory.max").write_text(f"{4 * hjs.GIB}\n", encoding="utf-8")
    (parent / "memory.current").write_text(f"{1 * hjs.GIB}\n", encoding="utf-8")

    # Discover cgroup2 mount from /proc/self/mountinfo as well.
    mountinfo = tmp_path / "mountinfo"
    mount_str = str(cg_root).replace(" ", r"\040")
    mountinfo.write_text(f"29 24 0:27 / {mount_str} rw,nosuid - cgroup2 cgroup2 rw\n", encoding="utf-8")

    reading = plat._linux_memory_reading(meminfo, cgroup_root=None, proc_self_cgroup=proc_cg, proc_self_mountinfo=mountinfo)
    assert reading.avail_bytes == 3 * hjs.GIB
    assert reading.total_bytes == 4 * hjs.GIB
    assert reading.cgroup_avail_bytes == 3 * hjs.GIB
    assert reading.cgroup_limit_bytes == 4 * hjs.GIB

    # And admission must refuse under the 8 GiB first-seat floor!
    res = hjs.acquire(
        "agent-a",
        "build",
        directory=tmp_path / "slot",
        now=T0,
        mem_fn=lambda: plat._linux_memory_reading(meminfo, cgroup_root=cg_root, proc_self_cgroup=proc_cg),
        boot_fn=lambda: HostBoot("linux", boot_id="cg-boot-1"),
    )
    assert res.code == hjs.EXIT_WAIT_MEMORY == 76


def test_linux_cgroup_v2_takes_smallest_headroom_across_ancestors_and_fails_closed_on_probe_error(tmp_path):
    """Pick the tightest (limit - usage) across multi-level ancestors; unreadable limit fails closed."""
    meminfo = tmp_path / "meminfo"
    meminfo.write_text("MemTotal: 67108864 kB\nMemAvailable: 33554432 kB\n", encoding="utf-8")

    cg_root = tmp_path / "cgroup"
    grandparent = cg_root / "slice"
    parent = grandparent / "group"
    leaf = parent / "leaf"
    leaf.mkdir(parents=True)
    proc_cg = tmp_path / "self_cgroup"
    proc_cg.write_text("0::/slice/group/leaf\n", encoding="utf-8")

    # Grandparent: 10 GiB limit, 8 GiB used -> 2 GiB headroom (tightest!).
    (grandparent / "memory.max").write_text(f"{10 * hjs.GIB}\n", encoding="utf-8")
    (grandparent / "memory.current").write_text(f"{8 * hjs.GIB}\n", encoding="utf-8")
    # Parent: 6 GiB limit, 1 GiB used -> 5 GiB headroom.
    (parent / "memory.max").write_text(f"{6 * hjs.GIB}\n", encoding="utf-8")
    (parent / "memory.current").write_text(f"{1 * hjs.GIB}\n", encoding="utf-8")
    # Leaf: max
    (leaf / "memory.max").write_text("max\n", encoding="utf-8")
    (leaf / "memory.current").write_text("0\n", encoding="utf-8")

    reading = plat._linux_memory_reading(meminfo, cgroup_root=cg_root, proc_self_cgroup=proc_cg)
    assert reading.avail_bytes == 2 * hjs.GIB
    assert reading.total_bytes == 6 * hjs.GIB

    # Probe error after identifying a finite limit (missing/corrupt memory.current) -> read_memory returns None (fail closed).
    (grandparent / "memory.current").unlink()
    assert hjs.read_memory(lambda: plat._linux_memory_reading(meminfo, cgroup_root=cg_root, proc_self_cgroup=proc_cg)) is None


def test_linux_cgroup_v2_subtree_mount_maps_relative_leaf_and_uses_raw_headroom(tmp_path):
    """A cgroup2 mount rooted at /tenant with membership /tenant/job must resolve to <mount>/job
    with strict raw headroom (limit - current, no inactive_file), and fail closed if the leaf is missing."""
    meminfo = tmp_path / "meminfo"
    meminfo.write_text(
        "MemTotal:       67108864 kB\n"
        "MemAvailable:   50331648 kB\n",  # 48 GiB host available
        encoding="utf-8",
    )
    cg_mount = tmp_path / "cg_mount"
    real_leaf = cg_mount / "job"
    real_leaf.mkdir(parents=True)

    # Ancestor (/tenant mounted at cg_mount): 4 GiB limit, 1 GiB used -> 3 GiB raw headroom.
    (cg_mount / "memory.max").write_text(f"{4 * hjs.GIB}\n", encoding="utf-8")
    (cg_mount / "memory.current").write_text(f"{1 * hjs.GIB}\n", encoding="utf-8")

    # Tighter leaf (/tenant/job -> <mount>/job): 2 GiB limit, 1 GiB used, 512 MiB inactive_file -> 1 GiB raw headroom.
    (real_leaf / "memory.max").write_text(f"{2 * hjs.GIB}\n", encoding="utf-8")
    (real_leaf / "memory.current").write_text(f"{1 * hjs.GIB}\n", encoding="utf-8")
    (real_leaf / "memory.stat").write_text(
        f"anon {512 * 1024 * 1024}\ninactive_file {512 * 1024 * 1024}\n",
        encoding="utf-8",
    )

    proc_cg = tmp_path / "self_cgroup"
    proc_cg.write_text("0::/tenant/job\n", encoding="utf-8")

    mountinfo = tmp_path / "mountinfo"
    mount_str = str(cg_mount).replace(" ", r"\040")
    mountinfo.write_text(f"35 24 0:27 /tenant {mount_str} rw,nosuid - cgroup2 cgroup2 rw\n", encoding="utf-8")

    reading = plat._linux_memory_reading(
        meminfo,
        cgroup_root=None,
        proc_self_cgroup=proc_cg,
        proc_self_mountinfo=mountinfo,
    )
    assert reading.total_bytes == 2 * hjs.GIB
    assert reading.avail_bytes == 1 * hjs.GIB
    assert reading.cgroup_limit_bytes == 2 * hjs.GIB
    assert reading.cgroup_avail_bytes == 1 * hjs.GIB

    # An established mapping whose leaf directory cannot be read must fail closed (read_memory -> None).
    for child in list(real_leaf.iterdir()):
        child.unlink()
    real_leaf.rmdir()
    assert (
        hjs.read_memory(
            lambda: plat._linux_memory_reading(
                meminfo,
                cgroup_root=None,
                proc_self_cgroup=proc_cg,
                proc_self_mountinfo=mountinfo,
            )
        )
        is None
    )

    # A cgroup2 mount rooted at an unrelated subtree (/other) cannot map /tenant/job -> fail closed.
    mountinfo.write_text(f"35 24 0:27 /other {mount_str} rw,nosuid - cgroup2 cgroup2 rw\n", encoding="utf-8")
    assert (
        hjs.read_memory(
            lambda: plat._linux_memory_reading(
                meminfo,
                cgroup_root=None,
                proc_self_cgroup=proc_cg,
                proc_self_mountinfo=mountinfo,
            )
        )
        is None
    )


def test_linux_cgroup_v1_only_refuses_with_diagnostic_and_blocks_status(tmp_path):
    """Case (a): Linux cgroup v1 memory controller must refuse with a clear 'not supported in 0.x' diagnostic
    instead of silently using host RAM, and status must report the same reason with admissions_blocked=True."""
    meminfo = tmp_path / "meminfo"
    meminfo.write_text("MemTotal: 67108864 kB\nMemAvailable: 50331648 kB\n", encoding="utf-8")
    proc_cg = tmp_path / "self_cgroup"
    proc_cg.write_text("4:memory:/docker/abc123\n2:cpu,cpuacct:/docker/abc123\n", encoding="utf-8")
    mountinfo = tmp_path / "mountinfo"
    mountinfo.write_text(
        "32 24 0:28 / /sys/fs/cgroup/memory rw,nosuid - cgroup cgroup rw,memory\n",
        encoding="utf-8",
    )

    mem_fn = lambda: plat._linux_memory_reading(
        meminfo,
        cgroup_root=None,
        proc_self_cgroup=proc_cg,
        proc_self_mountinfo=mountinfo,
    )
    boot_fn = lambda: HostBoot("linux", boot_id="cg-v1-boot")

    assert hjs.read_memory(mem_fn) is None
    res = hjs.acquire("agent-a", "build", directory=tmp_path / "slot", now=T0, mem_fn=mem_fn, boot_fn=boot_fn)
    assert res.code == hjs.EXIT_CANNOT_CHECK == 77
    assert "cgroup v1" in res.message.lower()
    assert "0.x" in res.message

    st = hjs.status(directory=tmp_path / "slot", now=T0, mem_fn=mem_fn, boot_fn=boot_fn)
    assert st["free_gb"] is None
    assert st["admissions_blocked"] is True
    assert any("cgroup v1" in w.lower() and "0.x" in w for w in st["warnings"])
    rendered = hjs.format_status(st)
    assert "blocked" in rendered.splitlines()[0].lower()
    assert "cgroup v1" in rendered.lower()


def test_linux_cgroup_v2_without_cgroup2_mount_refuses_with_diagnostic_and_blocks_status(tmp_path):
    """Case (b): cgroup v2 membership with zero cgroup2 mounts in mountinfo must refuse clearly
    (never silently fall back to host RAM) and report admissions_blocked=True in status."""
    meminfo = tmp_path / "meminfo"
    meminfo.write_text("MemTotal: 67108864 kB\nMemAvailable: 50331648 kB\n", encoding="utf-8")
    proc_cg = tmp_path / "self_cgroup"
    proc_cg.write_text("0::/kubepods/pod1\n", encoding="utf-8")
    mountinfo = tmp_path / "mountinfo"
    mountinfo.write_text("24 1 8:1 / / rw - ext4 /dev/sda1 rw\n", encoding="utf-8")

    mem_fn = lambda: plat._linux_memory_reading(
        meminfo,
        cgroup_root=None,
        proc_self_cgroup=proc_cg,
        proc_self_mountinfo=mountinfo,
    )
    boot_fn = lambda: HostBoot("linux", boot_id="cg-v2-nomount-boot")

    assert hjs.read_memory(mem_fn) is None
    res = hjs.acquire("agent-a", "build", directory=tmp_path / "slot", now=T0, mem_fn=mem_fn, boot_fn=boot_fn)
    assert res.code == hjs.EXIT_CANNOT_CHECK == 77
    assert "cgroup2 mount" in res.message.lower()
    assert "namespace" in res.message.lower()

    st = hjs.status(directory=tmp_path / "slot", now=T0, mem_fn=mem_fn, boot_fn=boot_fn)
    assert st["free_gb"] is None
    assert st["admissions_blocked"] is True
    assert any("cgroup2 mount" in w.lower() for w in st["warnings"])
    rendered = hjs.format_status(st)
    assert "blocked" in rendered.splitlines()[0].lower()
    assert "cgroup2 mount" in rendered.lower()


def test_linux_cgroup_v2_unmapped_mount_root_refuses_with_namespace_guidance_and_blocks_status(tmp_path):
    """Case (c): cgroup2 mount whose root does not cover process membership must refuse with
    actionable mount/namespace guidance and report the same reason with admissions_blocked=True in status."""
    meminfo = tmp_path / "meminfo"
    meminfo.write_text("MemTotal: 67108864 kB\nMemAvailable: 50331648 kB\n", encoding="utf-8")
    cg_mount = tmp_path / "cg_mount"
    cg_mount.mkdir()
    proc_cg = tmp_path / "self_cgroup"
    proc_cg.write_text("0::/tenant/job\n", encoding="utf-8")
    mountinfo = tmp_path / "mountinfo"
    mount_str = str(cg_mount).replace(" ", r"\040")
    mountinfo.write_text(f"35 24 0:27 /other {mount_str} rw,nosuid - cgroup2 cgroup2 rw\n", encoding="utf-8")

    mem_fn = lambda: plat._linux_memory_reading(
        meminfo,
        cgroup_root=None,
        proc_self_cgroup=proc_cg,
        proc_self_mountinfo=mountinfo,
    )
    boot_fn = lambda: HostBoot("linux", boot_id="cg-v2-unmapped-boot")

    res = hjs.acquire("agent-a", "build", directory=tmp_path / "slot", now=T0, mem_fn=mem_fn, boot_fn=boot_fn)
    assert res.code == hjs.EXIT_CANNOT_CHECK == 77
    assert "expose a matching cgroup" in res.message.lower()
    assert "namespace" in res.message.lower()

    st = hjs.status(directory=tmp_path / "slot", now=T0, mem_fn=mem_fn, boot_fn=boot_fn)
    assert st["free_gb"] is None
    assert st["admissions_blocked"] is True
    assert any("expose a matching cgroup" in w.lower() and "namespace" in w.lower() for w in st["warnings"])
    rendered = hjs.format_status(st)
    assert "blocked" in rendered.splitlines()[0].lower()
    assert "expose a matching cgroup" in rendered.lower()


def test_linux_cgroup_v2_absent_or_masked_mountinfo_refuses_even_if_default_tree_exists(tmp_path, monkeypatch):
    """Finding 1: cgroup v2 membership (`0::/job`) without a verified matching cgroup2 mount in mountinfo
    must refuse with exit 77 and commit no seat even when `/sys/fs/cgroup/job` exists with no `memory.max`."""
    meminfo = tmp_path / "meminfo"
    meminfo.write_text("MemTotal: 67108864 kB\nMemAvailable: 50331648 kB\n", encoding="utf-8")
    proc_cg = tmp_path / "self_cgroup"
    proc_cg.write_text("0::/job\n", encoding="utf-8")

    # Reviewer's fixture: fake /sys/fs/cgroup/job directory tree with no memory.max, and no mountinfo.
    fake_sys_cgroup = tmp_path / "sys_fs_cgroup"
    (fake_sys_cgroup / "job").mkdir(parents=True)
    missing_mountinfo = tmp_path / "missing_mountinfo"
    orig_resolve = plat._resolve_cgroup_v2_chain
    monkeypatch.setattr(
        plat,
        "_resolve_cgroup_v2_chain",
        lambda *args, **kwargs: orig_resolve(*args, default_root=fake_sys_cgroup, **kwargs),
    )

    boot_fn = lambda: HostBoot("linux", boot_id="cg-v2-nomountinfo-boot")

    # 1. Absent mountinfo must refuse with exit 77, mount/namespace guidance, and commit no seat.
    slot_dir_absent = tmp_path / "slot_absent"
    mem_fn_absent = lambda: plat._linux_memory_reading(
        meminfo,
        cgroup_root=None,
        proc_self_cgroup=proc_cg,
        proc_self_mountinfo=missing_mountinfo,
    )
    assert hjs.read_memory(mem_fn_absent) is None
    res_absent = hjs.acquire("agent-a", "build", directory=slot_dir_absent, now=T0, mem_fn=mem_fn_absent, boot_fn=boot_fn)
    assert res_absent.code == hjs.EXIT_CANNOT_CHECK == 77
    assert res_absent.lease_id is None
    assert "cgroup2 mount" in res_absent.message.lower()
    assert "namespace" in res_absent.message.lower()
    assert not (slot_dir_absent / hjs.LOCK_NAME).exists()

    st_absent = hjs.status(directory=slot_dir_absent, now=T0, mem_fn=mem_fn_absent, boot_fn=boot_fn)
    assert st_absent["free_gb"] is None
    assert st_absent["admissions_blocked"] is True
    assert st_absent["seats_in_use"] == 0
    assert any("cgroup2 mount" in w.lower() and "namespace" in w.lower() for w in st_absent["warnings"])

    # 2. Masked/empty mountinfo must also refuse with exit 77 and commit no seat.
    masked_mountinfo = tmp_path / "masked_mountinfo"
    masked_mountinfo.write_text("", encoding="utf-8")
    slot_dir_masked = tmp_path / "slot_masked"
    mem_fn_masked = lambda: plat._linux_memory_reading(
        meminfo,
        cgroup_root=None,
        proc_self_cgroup=proc_cg,
        proc_self_mountinfo=masked_mountinfo,
    )
    res_masked = hjs.acquire("agent-a", "build", directory=slot_dir_masked, now=T0, mem_fn=mem_fn_masked, boot_fn=boot_fn)
    assert res_masked.code == hjs.EXIT_CANNOT_CHECK == 77
    assert res_masked.lease_id is None
    assert "cgroup2 mount" in res_masked.message.lower()
    assert "namespace" in res_masked.message.lower()
    assert not (slot_dir_masked / hjs.LOCK_NAME).exists()


def test_linux_host_without_memory_controller_keeps_using_host_ram(tmp_path):
    """A non-container host with no memory controller at all continues using host RAM."""
    meminfo = tmp_path / "meminfo"
    meminfo.write_text("MemTotal: 67108864 kB\nMemAvailable: 33554432 kB\n", encoding="utf-8")
    mountinfo = tmp_path / "mountinfo"
    mountinfo.write_text("24 1 8:1 / / rw - ext4 /dev/sda1 rw\n", encoding="utf-8")
    boot_fn = lambda: HostBoot("linux", boot_id="host-nomemcg-boot")

    # 1. Only non-memory controllers in /proc/self/cgroup (no memory controller, no v2).
    proc_cg_non_mem = tmp_path / "self_cgroup_non_mem"
    proc_cg_non_mem.write_text("1:name=systemd:/user.slice\n2:cpu:/\n", encoding="utf-8")
    mem_fn_1 = lambda: plat._linux_memory_reading(
        meminfo,
        cgroup_root=None,
        proc_self_cgroup=proc_cg_non_mem,
        proc_self_mountinfo=mountinfo,
    )
    r1 = plat._linux_memory_reading(
        meminfo,
        cgroup_root=None,
        proc_self_cgroup=proc_cg_non_mem,
        proc_self_mountinfo=mountinfo,
    )
    assert r1.avail_bytes == 32 * hjs.GIB and r1.total_bytes == 64 * hjs.GIB
    st1 = hjs.status(directory=tmp_path / "slot1", now=T0, mem_fn=mem_fn_1, boot_fn=boot_fn)
    assert st1["admissions_blocked"] is False
    assert hjs.acquire("agent-a", "build", directory=tmp_path / "slot1", now=T0, mem_fn=mem_fn_1, boot_fn=boot_fn).code == 0

    # 2. Mounted cgroup2 hierarchy with no memory.max (memory controller not enabled).
    cg_mount = tmp_path / "cg2_no_mem"
    cg_mount.mkdir()
    proc_cg_v2 = tmp_path / "self_cgroup_v2"
    proc_cg_v2.write_text("0::/\n", encoding="utf-8")
    mountinfo_v2 = tmp_path / "mountinfo_v2"
    mount_str = str(cg_mount).replace(" ", r"\040")
    mountinfo_v2.write_text(f"29 24 0:27 / {mount_str} rw,nosuid - cgroup2 cgroup2 rw\n", encoding="utf-8")
    r2 = plat._linux_memory_reading(
        meminfo,
        cgroup_root=None,
        proc_self_cgroup=proc_cg_v2,
        proc_self_mountinfo=mountinfo_v2,
    )
    assert r2.avail_bytes == 32 * hjs.GIB and r2.total_bytes == 64 * hjs.GIB


# --------------------------------------------------------------------------- Linux (boot_id, start_ticks) liveness


def _make_proc_stat(comm: str, state: str, start_ticks: int) -> str:
    # /proc/<pid>/stat: pid (comm) state + 18 fields before starttime (index 19 after ')')
    middle = " ".join(["0"] * 18)
    return f"1234 ({comm}) {state} {middle} {start_ticks} 0 0\n"


def test_linux_identity_uses_boot_id_and_start_ticks_not_btime(tmp_path):
    proc = tmp_path / "proc"
    (proc / "self").mkdir(parents=True)
    (proc / "self" / "stat").write_text(_make_proc_stat("python", "R", 100), encoding="utf-8")
    (proc / "sys" / "kernel" / "random").mkdir(parents=True)
    boot_id = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
    (proc / "sys" / "kernel" / "random" / "boot_id").write_text(boot_id + "\n", encoding="utf-8")
    (proc / "1234").mkdir()
    (proc / "1234" / "stat").write_text(_make_proc_stat("heavy (job)", "S", 987654), encoding="utf-8")
    # Notice: NO /proc/stat btime file exists at all!

    info = plat._identity_posix(1234, proc_root=proc)
    assert info.state == "alive"
    assert info.start_ticks == 987654
    assert info.boot_id == boot_id

    # Same (boot_id, start_ticks) -> live regardless of any wall-clock / NTP drift.
    verdict, _ = hjs.judge_process(1234, None, lambda _p: info, start_ticks=987654, boot_id=boot_id)
    assert verdict == "live"

    # Reused PID (different start_ticks) -> positively gone.
    verdict_reuse, _ = hjs.judge_process(1234, None, lambda _p: info, start_ticks=111111, boot_id=boot_id)
    assert verdict_reuse == "gone"

    # Reboot (different boot_id, even with identical start_ticks) -> positively gone.
    verdict_boot, _ = hjs.judge_process(1234, None, lambda _p: info, start_ticks=987654, boot_id="other-boot-id")
    assert verdict_boot == "gone"

    # Zombie process ('Z') -> positively gone.
    (proc / "1234" / "stat").write_text(_make_proc_stat("heavy", "Z", 987654), encoding="utf-8")
    assert plat._identity_posix(1234, proc_root=proc).state == "gone"


# --------------------------------------------------------------------------- Windows commit charge & macOS error


def test_windows_commit_charge_exposed_in_status_without_gating_admission(tmp_path):
    """Low commit charge (2 GiB) is reported in status, but admission gates on physical memory (24 GiB)."""
    boot = HostBoot("windows", boot_time=1_700_000_000.0, uptime_seconds=500.0)
    reader = lambda: MemoryReading(
        avail_bytes=24 * hjs.GIB,
        total_bytes=64 * hjs.GIB,
        commit_avail_bytes=2 * hjs.GIB,
        commit_total_bytes=72 * hjs.GIB,
    )
    info = hjs.status(directory=tmp_path, now=T0, mem_fn=reader, boot_fn=lambda: boot)
    assert info["commit_free_gb"] == 2.0
    assert info["commit_total_gb"] == 72.0
    assert info["commit_free_bytes"] == 2 * hjs.GIB
    assert "Available commit charge: 2.0 of 72.0 GiB" in hjs.format_status(info)

    # Admission STILL succeeds because physical available is 24 GiB (commit is informational only in round 2).
    res = hjs.acquire("agent-a", "build", directory=tmp_path, now=T0, mem_fn=reader, boot_fn=lambda: boot)
    assert res.code == 0


def test_macos_fails_with_clear_unsupported_message_not_silent_77(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(plat.sys, "platform", "darwin")
    with pytest.raises(UnsupportedPlatformError, match="macOS is not supported yet"):
        hjs.read_memory()

    # Every CLI subcommand returns exit code 2 with a clear message and does not touch state.
    commands = [
        ["acquire", "--dir", str(tmp_path), "agent-a", "build"],
        ["release", "--dir", str(tmp_path), "agent-a", "lease-1"],
        ["status", "--dir", str(tmp_path)],
        ["drain", "--dir", str(tmp_path)],
        ["resume", "--dir", str(tmp_path)],
        ["repair-queue", "--dir", str(tmp_path)],
        ["run", "--dir", str(tmp_path), "agent-a", "build", "--", "echo", "hi"],
    ]
    for argv in commands:
        code = hjs.main(argv)
        assert code == hjs.EXIT_USAGE == 2, argv
        assert "macOS is not supported yet" in capsys.readouterr().err, argv

    # Python API release() and resume() also refuse clearly without touching state.
    rel = hjs.release("agent-a", "lease-1", directory=tmp_path)
    assert rel.code == hjs.EXIT_USAGE == 2 and "macOS is not supported yet" in rel.message
    res = hjs.resume(directory=tmp_path)
    assert res.code == hjs.EXIT_USAGE == 2 and "macOS is not supported yet" in res.message
    assert list(tmp_path.iterdir()) == []


def test_posix_top_processes_parser(monkeypatch):
    monkeypatch.setattr(plat.sys, "platform", "linux")
    ps_out = "node 1048576\nnode 2097152\nchrome 4194304\n"

    def fake_ps(argv, timeout=None):
        assert argv[0] == "ps"
        return subprocess.CompletedProcess(argv, 0, stdout=ps_out, stderr="")

    top = hjs.top_processes(5, run_fn=fake_ps)
    assert top == [("chrome", 4.0, 1), ("node", 3.0, 2)]


# --------------------------------------------------------------------------- real host OS smoke tests


def test_real_host_os_probes_smoke():
    reading = hjs.read_memory()
    assert reading is not None and reading.total_bytes > hjs.GIB and 0 <= reading.avail_bytes <= reading.total_bytes
    boot = hjs.host_boot_identity()
    if sys.platform == "win32":
        assert boot.platform == "windows" and boot.uptime_seconds is not None and boot.boot_time is None
        assert reading.commit_avail_bytes is not None and reading.commit_total_bytes is not None
    elif sys.platform.startswith("linux"):
        assert boot.platform == "linux" and boot.boot_id

    me = hjs.process_identity(os.getpid())
    assert me.state == "alive"
    verdict, _ = hjs.judge_process(os.getpid(), me.started, start_ticks=me.start_ticks, boot_id=me.boot_id)
    assert verdict == "live"

    # Spawn a trivial short-lived child and confirm it reads as gone after exit.
    proc = subprocess.Popen([sys.executable, "-c", "pass"])
    proc.wait(timeout=15)
    assert hjs.process_identity(proc.pid).state == "gone"


# --------------------------------------------------------------------------- config precedence


def test_config_precedence_and_invalid_config_fail_closed(tmp_path, monkeypatch):
    boot = HostBoot("linux", boot_id="boot-cfg-1")
    # Config file sets first floor to 12 GiB.
    (tmp_path / hjs.CONFIG_NAME).write_text(
        json.dumps({"first_seat_min_free_gib": 12, "second_seat_min_free_gib": 24, "max_seats": 1}),
        encoding="utf-8",
    )
    r_low = hjs.acquire("agent-a", "build", directory=tmp_path, now=T0, mem_fn=lambda: (10 * hjs.GIB, 64 * hjs.GIB), boot_fn=lambda: boot)
    assert r_low.code == 76

    # Env var overrides config file down to 6 GiB.
    monkeypatch.setenv("HEAVY_SLOT_MIN_FREE_GIB", "6")
    r_ok = hjs.acquire("agent-a", "build", directory=tmp_path, now=T0, mem_fn=lambda: (10 * hjs.GIB, 64 * hjs.GIB), boot_fn=lambda: boot)
    assert r_ok.code == 0 and r_ok.lease_id
    assert hjs.release("agent-a", r_ok.lease_id, directory=tmp_path).code == 0

    # Explicit SlotConfig overrides env var.
    r_explicit = hjs.acquire(
        "agent-a",
        "build",
        directory=tmp_path,
        now=T0,
        mem_fn=lambda: (10 * hjs.GIB, 64 * hjs.GIB),
        boot_fn=lambda: boot,
        config=SlotConfig(first_seat_min_free_bytes=16 * hjs.GIB),
    )
    assert r_explicit.code == 76

    # Corrupt config file fails closed (77).
    monkeypatch.delenv("HEAVY_SLOT_MIN_FREE_GIB")
    (tmp_path / hjs.CONFIG_NAME).write_bytes(b"\xff\xfeinvalid")
    r_corrupt = hjs.acquire("agent-a", "build", directory=tmp_path, now=T0, mem_fn=lambda: (32 * hjs.GIB, 64 * hjs.GIB), boot_fn=lambda: boot)
    assert r_corrupt.code == hjs.EXIT_CANNOT_CHECK == 77


def test_status_leads_with_blocked_and_recovery_details_even_when_seat_is_held(tmp_path, monkeypatch):
    """Plain status must lead with BLOCKED and show the exact repair command (queue damage) or the exact
    file/variable to fix (config error), even while one seat is currently held."""
    from heavy_job_slot import _state

    boot = HostBoot("linux", boot_id="boot-blocked-held")
    mem_ok = lambda: MemoryReading(32 * hjs.GIB, 64 * hjs.GIB)

    # Seat 1 is actively held.
    acq = hjs.acquire("agent-a", "build", directory=tmp_path, now=T0, mem_fn=mem_ok, boot_fn=lambda: boot)
    assert acq.code == 0 and acq.lease_id

    # 1. Damaged waiter queue + 1 seat held -> leads with BLOCKED, shows occupancy, and names exact repair command.
    (tmp_path / hjs.WAITERS_NAME).write_bytes(b"{broken-waiters")
    st_q = hjs.status(directory=tmp_path, now=T0, mem_fn=mem_ok, boot_fn=lambda: boot)
    assert st_q["seats_in_use"] == 1
    assert st_q["waiters_corrupt"] is True
    assert st_q["admissions_blocked"] is True
    text_q = hjs.format_status(st_q)
    expected_repair = _state.format_cli_command("repair-queue", folder=tmp_path)
    assert "BLOCKED" in text_q.splitlines()[0]
    assert "1 of 2 seats" in text_q.splitlines()[0]
    assert expected_repair in text_q
    (tmp_path / hjs.WAITERS_NAME).unlink()

    # 2. Invalid config file + 1 seat held -> leads with BLOCKED and names the exact config file to fix.
    cfg_path = tmp_path / hjs.CONFIG_NAME
    cfg_path.write_text("{bad-json", encoding="utf-8")
    st_cfg = hjs.status(directory=tmp_path, now=T0, mem_fn=mem_ok, boot_fn=lambda: boot)
    assert st_cfg["seats_in_use"] == 1
    assert st_cfg["config_error"] is True
    assert st_cfg["admissions_blocked"] is True
    text_cfg = hjs.format_status(st_cfg)
    assert "BLOCKED" in text_cfg.splitlines()[0]
    assert "1 of 2 seats" in text_cfg.splitlines()[0]
    assert str(cfg_path) in text_cfg
    cfg_path.unlink()

    # 3. Invalid env var + 1 seat held -> leads with BLOCKED and names the exact env var to fix.
    monkeypatch.setenv("HEAVY_SLOT_MIN_FREE_GIB", "not-a-number")
    st_env = hjs.status(directory=tmp_path, now=T0, mem_fn=mem_ok, boot_fn=lambda: boot)
    assert st_env["seats_in_use"] == 1
    assert st_env["config_error"] is True
    assert st_env["admissions_blocked"] is True
    text_env = hjs.format_status(st_env)
    assert "BLOCKED" in text_env.splitlines()[0]
    assert "1 of 2 seats" in text_env.splitlines()[0]
    assert "HEAVY_SLOT_MIN_FREE_GIB" in text_env


@pytest.mark.parametrize(
    "bad_cfg",
    [
        {"max_seats": 1.9},
        {"lock_ttl_minutes": 90.5},
        {"waiter_ttl_minutes": 15.2},
        {"lock_ttl_minutes": 10**12},
        {"waiter_ttl_minutes": 10**12},
        {"first_seat_min_free_gib": 1e308},
    ],
    ids=[
        "fractional-max-seats",
        "fractional-lock-ttl",
        "fractional-waiter-ttl",
        "oversized-lock-ttl",
        "oversized-waiter-ttl",
        "overflow-gib",
    ],
)
def test_config_rejects_fractional_integers_and_oversized_ttls(tmp_path, bad_cfg):
    boot = HostBoot("linux", boot_id="boot-cfg-bounds")
    (tmp_path / hjs.CONFIG_NAME).write_text(json.dumps(bad_cfg), encoding="utf-8")
    res = hjs.acquire(
        "agent-a",
        "build",
        directory=tmp_path,
        now=T0,
        mem_fn=lambda: (32 * hjs.GIB, 64 * hjs.GIB),
        boot_fn=lambda: boot,
    )
    assert res.code == hjs.EXIT_CANNOT_CHECK == 77
    assert "invalid" in res.message.lower()


# --------------------------------------------------------------------------- static safety & external privacy scan


def _load_denylist(repo_root: Path) -> list[str]:
    """Load denied tokens from HEAVY_SLOT_DENYLIST or an external HEAVY_SLOT_DENYLIST_FILE."""
    tokens: list[str] = []
    raw_env = os.environ.get("HEAVY_SLOT_DENYLIST", "")
    for piece in raw_env.replace(",", "\n").splitlines():
        item = piece.strip()
        if item:
            tokens.append(item)

    file_env = os.environ.get("HEAVY_SLOT_DENYLIST_FILE", "").strip()
    if file_env:
        deny_path = Path(file_env).expanduser().resolve()
        if deny_path.is_relative_to(repo_root.resolve()):
            raise AssertionError("HEAVY_SLOT_DENYLIST_FILE must live outside the repository.")
        for line in deny_path.read_text(encoding="utf-8").splitlines():
            item = line.strip()
            if item and not item.startswith("#"):
                tokens.append(item)

    return list(dict.fromkeys(tokens))


def _tracked_files(repo_root: Path) -> list[Path]:
    """Return every tracked file in the repository (docs and this test included)."""
    try:
        proc = subprocess.run(
            ["git", "ls-files", "-z"],
            cwd=repo_root,
            capture_output=True,
            timeout=15,
            check=False,
        )
        if proc.returncode == 0:
            files: list[Path] = []
            for entry in proc.stdout.split(b"\x00"):
                if not entry:
                    continue
                path = repo_root / entry.decode("utf-8", errors="surrogateescape")
                if not path.is_dir():
                    files.append(path)
            return files
    except (OSError, subprocess.SubprocessError):
        pass

    ignored = {".git", "__pycache__", ".pytest_cache", "build", "dist"}
    files = []
    for path in repo_root.rglob("*"):
        if not path.is_file():
            continue
        rel_parts = path.relative_to(repo_root).parts
        if any(p in ignored or p.endswith(".egg-info") or p.startswith(".") for p in rel_parts):
            continue
        files.append(path)
    return files


def _find_denied_matches(files: list[Path], tokens: list[str], *, repo_root: Path | None = None) -> list[str]:
    """Scan every file in ``files`` (failing on any unreadable file) and return only ``file:line`` hits."""
    needles = [tok.casefold() for tok in tokens if tok]
    hits: list[str] = []
    for path in files:
        if repo_root is not None:
            try:
                display = path.resolve().relative_to(repo_root.resolve()).as_posix()
            except ValueError:
                display = str(path)
        else:
            display = str(path)
        try:
            raw = path.read_bytes()
        except OSError as exc:
            raise AssertionError(f"Unreadable tracked file: {display} ({exc})") from exc
        text = raw.decode("utf-8", errors="ignore")
        for lineno, line in enumerate(text.splitlines(), start=1):
            folded_line = line.casefold()
            if any(needle in folded_line for needle in needles):
                hits.append(f"{display}:{lineno}")
    return hits


def test_public_package_never_uses_os_kill():
    repo_root = Path(__file__).resolve().parents[1]
    for path in (repo_root / "src" / "heavy_job_slot").glob("*.py"):
        text = path.read_text(encoding="utf-8")
        assert "os.kill(" not in text, f"Forbidden os.kill( found in {path}"


def test_privacy_scanner_includes_docs_and_own_test_file(tmp_path, monkeypatch):
    """Verify the scanner covers docs and this test file itself, and reads external deny lists."""
    repo_root = Path(__file__).resolve().parents[1]
    tracked = {p.resolve() for p in _tracked_files(repo_root)}
    assert Path(__file__).resolve() in tracked
    assert (repo_root / "README.md").resolve() in tracked

    fake_repo = tmp_path / "repo"
    fake_doc = fake_repo / "docs" / "guide.md"
    fake_doc.parent.mkdir(parents=True)
    fake_doc.write_text("Contains sample-token-alpha in docs.\n", encoding="utf-8")
    fake_test = fake_repo / "test_self.py"
    fake_test.write_text("value = 'sample-token-beta'\n", encoding="utf-8")

    # External deny-list file outside fake_repo + env var both load cleanly.
    ext_file = tmp_path / "external-denylist.txt"
    ext_file.write_text("# comment\nsample-token-alpha\n", encoding="utf-8")
    monkeypatch.setenv("HEAVY_SLOT_DENYLIST", "sample-token-beta")
    monkeypatch.setenv("HEAVY_SLOT_DENYLIST_FILE", str(ext_file))
    tokens = _load_denylist(fake_repo)
    assert tokens == ["sample-token-beta", "sample-token-alpha"]

    hits = _find_denied_matches([fake_doc, fake_test], tokens, repo_root=fake_repo)
    assert hits == ["docs/guide.md:1", "test_self.py:1"]
    assert all("sample-token-" not in h for h in hits)

    # A deny-list file placed inside the repo is rejected.
    inside_file = fake_repo / "inside.txt"
    inside_file.write_text("sample-token-alpha\n", encoding="utf-8")
    monkeypatch.setenv("HEAVY_SLOT_DENYLIST_FILE", str(inside_file))
    with pytest.raises(AssertionError, match="outside the repository"):
        _load_denylist(fake_repo)


def test_no_denied_tokens_in_tracked_files():
    """Scan every tracked file (docs and this test included) using an external deny list."""
    repo_root = Path(__file__).resolve().parents[1]
    tokens = _load_denylist(repo_root)
    if not tokens:
        pytest.skip(
            "No external deny list configured; set HEAVY_SLOT_DENYLIST or HEAVY_SLOT_DENYLIST_FILE "
            "(outside the repository) to run the private-token scan."
        )
    files = _tracked_files(repo_root)
    assert Path(__file__).resolve() in {p.resolve() for p in files}
    hits = _find_denied_matches(files, tokens, repo_root=repo_root)
    assert not hits, "Denied token match at: " + ", ".join(hits)


def test_privacy_scanner_fails_on_unreadable_file_and_prints_only_file_line(tmp_path):
    """Scanner must fail on unreadable tracked files and report only file:line (never the private value)."""
    fake_repo = tmp_path / "repo"
    fake_doc = fake_repo / "guide.md"
    fake_doc.parent.mkdir(parents=True)
    secret = "private-token-never-print-me"
    fake_doc.write_text(f"line 1\ncontains {secret} here\n", encoding="utf-8")

    hits = _find_denied_matches([fake_doc], [secret])
    assert hits == [f"{fake_doc}:2"]
    assert all(secret not in str(h) for h in hits)

    # An unreadable tracked path (missing file or directory) must FAIL, never be silently skipped.
    unreadable = fake_repo / "missing-or-unreadable.txt"
    with pytest.raises((OSError, AssertionError)):
        _find_denied_matches([unreadable], [secret])

