"""Platform probes: exact-byte memory, Linux cgroup v2, boot identity, read-only liveness."""

from __future__ import annotations

import csv
import io
import math
import os
import subprocess
import sys
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path

GIB = 1024**3
START_TOLERANCE_SECONDS = 1.0
TASKLIST_TIMEOUT_SECONDS = 20

MSG_MACOS_UNSUPPORTED = (
    "macOS is not supported yet. heavy-job-slot currently supports Windows and Linux "
    "(macOS support is planned for a future release)."
)
_MOUNT_ESCAPES = ((r"\040", " "), (r"\011", "\t"), (r"\012", "\n"), (r"\134", "\\"))
_CGROUP_MOUNT_HINT = (
    "Expose a matching cgroup2 mount or run heavy-slot in the appropriate cgroup/mount namespace."
)


class UnsupportedPlatformError(NotImplementedError):
    """Raised when running default platform probes on an unsupported OS (such as macOS)."""


class MemoryProbeError(ValueError):
    """Raised when a platform probe detects an unsupported or unresolvable memory limit."""


def ensure_supported_platform() -> None:
    if sys.platform == "darwin":
        raise UnsupportedPlatformError(MSG_MACOS_UNSUPPORTED)


def _cgroup_error(prefix: str, *, fallback_reason: bool = False) -> MemoryProbeError:
    why = (
        "refusing admission rather than falling back to host RAM." if fallback_reason
        else "refusing admission because memory limits cannot be verified."
    )
    return MemoryProbeError(f"{prefix}; {why} {_CGROUP_MOUNT_HINT}")


# --------------------------------------------------------------------------- memory


@dataclass(frozen=True)
class MemoryReading:
    """Exact-byte memory snapshot from the OS (plus optional Windows commit or Linux cgroup)."""
    avail_bytes: int
    total_bytes: int
    commit_avail_bytes: int | None = None
    commit_total_bytes: int | None = None
    cgroup_avail_bytes: int | None = None
    cgroup_limit_bytes: int | None = None


def _valid_int_bytes(value: object) -> int | None:
    return None if isinstance(value, bool) or not isinstance(value, int) or value < 0 else value


def normalize_memory_reading(value: object) -> MemoryReading | None:
    """Validate a MemoryReading or ``(avail_bytes, total_bytes)`` pair. Never raises."""
    if isinstance(value, (tuple, list)) and len(value) == 2:
        value = MemoryReading(value[0], value[1])
    if not isinstance(value, MemoryReading):
        return None
    avail, total = _valid_int_bytes(value.avail_bytes), _valid_int_bytes(value.total_bytes)
    if avail is None or total is None or total <= 0 or avail > total:
        return None
    names = ("commit_avail_bytes", "commit_total_bytes", "cgroup_avail_bytes", "cgroup_limit_bytes")
    opts = {name: getattr(value, name) for name in names}
    if any(raw is not None and _valid_int_bytes(raw) is None for raw in opts.values()):
        return None
    return MemoryReading(avail_bytes=avail, total_bytes=total, **opts)


def _windows_memory_reading() -> MemoryReading:
    import ctypes
    from ctypes import wintypes

    class MEMORYSTATUSEX(ctypes.Structure):
        _fields_ = [
            ("dwLength", wintypes.DWORD),
            ("dwMemoryLoad", wintypes.DWORD),
            *((field, ctypes.c_ulonglong) for field in (
                "ullTotalPhys", "ullAvailPhys", "ullTotalPageFile", "ullAvailPageFile",
                "ullTotalVirtual", "ullAvailVirtual", "ullAvailExtendedVirtual",
            )),
        ]

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.GlobalMemoryStatusEx.argtypes = [ctypes.POINTER(MEMORYSTATUSEX)]
    kernel32.GlobalMemoryStatusEx.restype = wintypes.BOOL
    mem = MEMORYSTATUSEX(dwLength=ctypes.sizeof(MEMORYSTATUSEX))
    if not kernel32.GlobalMemoryStatusEx(ctypes.byref(mem)):
        raise OSError(f"GlobalMemoryStatusEx failed (error {ctypes.get_last_error()})")
    return MemoryReading(
        int(mem.ullAvailPhys), int(mem.ullTotalPhys),
        commit_avail_bytes=int(mem.ullAvailPageFile), commit_total_bytes=int(mem.ullTotalPageFile),
    )


def _proc_meminfo_bytes(meminfo_path: Path = Path("/proc/meminfo")) -> tuple[int, int]:
    """Parse MemAvailable and MemTotal in exact bytes from ``/proc/meminfo``."""
    found: dict[str, int] = {}
    for line in meminfo_path.read_text(encoding="utf-8").splitlines():
        name, sep, rest = line.partition(":")
        key = name.strip()
        if sep and key in ("MemAvailable", "MemTotal") and (parts := rest.split()):
            found[key] = int(parts[0]) * 1024  # kB -> bytes
            if len(found) == 2:
                return found["MemAvailable"], found["MemTotal"]
    raise KeyError("MemAvailable or MemTotal missing from /proc/meminfo")


def _parse_cgroup_path(raw: str) -> list[str] | None:
    """Parse an absolute POSIX cgroup path into clean segments, rejecting ``.`` / ``..``."""
    cleaned = raw.strip()
    if not cleaned.startswith("/"):
        return None
    parts = [part for part in cleaned.split("/") if part]
    return None if any(part in (".", "..") for part in parts) else parts


def _find_cgroup_v2_mounts(
    mountinfo_path: Path = Path("/proc/self/mountinfo"),
) -> tuple[list[tuple[list[str] | None, Path]], bool]:
    """Return ``(mounts, mountinfo_present)`` of ``(mount_root_parts, mount_point)``."""
    try:
        text = mountinfo_path.read_text(encoding="utf-8")
    except OSError:
        return [], False
    mounts: list[tuple[list[str] | None, Path]] = []
    for line in text.splitlines():
        left, sep, right = line.partition(" - ")
        rfields, lfields = right.split(), left.split()
        if sep and rfields and rfields[0] == "cgroup2" and len(lfields) >= 5:
            unescaped = []
            for raw in (lfields[3], lfields[4]):
                for esc, char in _MOUNT_ESCAPES:
                    raw = raw.replace(esc, char)
                unescaped.append(raw)
            mounts.append((_parse_cgroup_path(unescaped[0]), Path(unescaped[1])))
    return mounts, True


def _read_process_cgroup_membership(
    proc_self_cgroup: Path = Path("/proc/self/cgroup"),
) -> tuple[list[str] | None, str | None]:
    """Return ``(v2_segments, v1_memory_path)`` parsed from ``/proc/self/cgroup``."""
    try:
        text = proc_self_cgroup.read_text(encoding="utf-8")
    except FileNotFoundError:
        return None, None
    v2_parts: list[str] | None = None
    v1_memory_path: str | None = None
    for line in text.splitlines():
        parts = line.split(":", 2)
        if len(parts) != 3:
            continue
        hierarchy, controllers_raw, raw_path = parts
        if hierarchy == "0" and controllers_raw == "":
            v2_parts = _parse_cgroup_path(raw_path)
            if v2_parts is None:
                raise MemoryProbeError(
                    f"Invalid Linux cgroup v2 path in {proc_self_cgroup}: {raw_path!r}."
                )
        elif "memory" in {ctrl.strip() for ctrl in controllers_raw.split(",") if ctrl.strip()}:
            v1_memory_path = raw_path.strip() or "/"
    return v2_parts, v1_memory_path


def _resolve_cgroup_v2_chain(
    cgroup_root: Path | None = None,
    proc_self_cgroup: Path = Path("/proc/self/cgroup"),
    proc_self_mountinfo: Path = Path("/proc/self/mountinfo"),
    default_root: Path = Path("/sys/fs/cgroup"),
) -> tuple[list[Path], bool]:
    """Return ``(chain_leaf_to_mount, mapping_established)`` for this process's cgroup v2.

    Fails closed via ``MemoryProbeError`` on cgroup v1 or unresolvable v2 mounts.
    """
    del default_root  # Kept for signature compatibility; mounts are verified via mountinfo.
    cgroup_parts, v1_memory_path = _read_process_cgroup_membership(proc_self_cgroup)
    if v1_memory_path is not None:
        raise MemoryProbeError(
            f"Linux cgroup v1 memory controller detected ({v1_memory_path}), which is not "
            "supported in 0.x; refusing admission rather than falling back to host RAM. "
            "Run on a host or container using cgroup v2."
        )
    if cgroup_root is not None:
        mount_point, established = cgroup_root, cgroup_parts is not None
        rel_parts = list(cgroup_parts or ())
    else:
        mounts, mountinfo_present = _find_cgroup_v2_mounts(proc_self_mountinfo)
        if cgroup_parts is None:
            return ([mounts[0][1]], False) if mounts else ([], False)
        cgroup_path_str = "/" + "/".join(cgroup_parts)
        if not mountinfo_present or not mounts:
            reason = (
                f"{proc_self_mountinfo} is absent or unreadable so no cgroup2 mount can be verified"
                if not mountinfo_present
                else f"no cgroup2 mount is visible in {proc_self_mountinfo}"
            )
            raise _cgroup_error(
                f"Process belongs to Linux cgroup v2 ({cgroup_path_str}), but {reason}",
                fallback_reason=True,
            )
        matching = [
            (root_parts, mount_dir)
            for root_parts, mount_dir in mounts
            if root_parts is not None and cgroup_parts[: len(root_parts)] == root_parts
        ]
        if not matching:
            raise _cgroup_error(
                f"No cgroup2 mount in {proc_self_mountinfo} covers process cgroup path "
                f"{cgroup_path_str}"
            )
        # Prefer the shortest mount_root so the widest ancestor chain is inspected.
        mount_root_parts, mount_point = min(matching, key=lambda item: len(item[0]))
        rel_parts, established = cgroup_parts[len(mount_root_parts) :], True

    cur = mount_point.joinpath(*rel_parts)
    chain = [cur]
    while cur != mount_point:
        cur = cur.parent
        chain.append(cur)
    return chain, established


def _cgroup_v2_memory_bytes(
    cgroup_root: Path | None = Path("/sys/fs/cgroup"),
    proc_self_cgroup: Path = Path("/proc/self/cgroup"),
    proc_self_mountinfo: Path = Path("/proc/self/mountinfo"),
) -> tuple[int, int] | None:
    """Return tightest raw ``(avail_bytes, limit_bytes)`` across mapped cgroup v2 ancestors."""
    chain, established = _resolve_cgroup_v2_chain(
        cgroup_root, proc_self_cgroup, proc_self_mountinfo
    )
    if not chain:
        return None
    if established:
        leaf = chain[0]
        if not leaf.is_dir():
            raise _cgroup_error(f"Mapped Linux cgroup v2 leaf directory does not exist ({leaf})")
        try:
            os.listdir(leaf)
        except OSError as exc:
            raise _cgroup_error(
                f"Mapped Linux cgroup v2 leaf directory is unreadable ({leaf}: {exc})"
            ) from exc

    best_avail: int | None = None
    best_limit: int | None = None
    for folder in chain:
        max_file = folder / "memory.max"
        try:
            raw_max = max_file.read_text(encoding="utf-8").strip()
        except FileNotFoundError:
            continue
        if raw_max == "max":
            continue
        if not raw_max:
            raise ValueError(f"empty cgroup memory.max at {max_file}")
        limit = int(raw_max)
        if limit <= 0:
            raise ValueError(f"non-positive cgroup memory.max at {max_file}: {limit}")
        current = int((folder / "memory.current").read_text(encoding="utf-8").strip())
        if current < 0:
            raise ValueError(f"negative cgroup memory.current at {folder}: {current}")
        avail = max(0, limit - current)
        best_avail = avail if best_avail is None else min(best_avail, avail)
        best_limit = limit if best_limit is None else min(best_limit, limit)
    return None if best_avail is None or best_limit is None else (best_avail, best_limit)


def _linux_memory_reading(
    meminfo_path: Path = Path("/proc/meminfo"), cgroup_root: Path | None = None,
    proc_self_cgroup: Path = Path("/proc/self/cgroup"),
    proc_self_mountinfo: Path = Path("/proc/self/mountinfo"),
) -> MemoryReading:
    host_avail, host_total = _proc_meminfo_bytes(meminfo_path)
    cgroup = _cgroup_v2_memory_bytes(cgroup_root, proc_self_cgroup, proc_self_mountinfo)
    if cgroup is not None:
        cg_avail, cg_limit = cgroup
        return MemoryReading(
            min(host_avail, cg_avail), min(host_total, cg_limit),
            cgroup_avail_bytes=cg_avail, cgroup_limit_bytes=cg_limit,
        )
    return MemoryReading(host_avail, host_total)


MemoryReader = Callable[[], MemoryReading | tuple[int, int] | None]


def read_memory_diagnostic(
    reader: MemoryReader | None = None,
) -> tuple[MemoryReading | None, str | None]:
    """Return ``(validated_reading, diagnostic_error)``; raises on macOS default reader."""
    try:
        if reader is not None:
            value = reader()
        else:
            ensure_supported_platform()
            if sys.platform == "win32":
                value = _windows_memory_reading()
            else:
                value = _linux_memory_reading() if Path("/proc/meminfo").exists() else None
    except UnsupportedPlatformError:
        raise
    except MemoryProbeError as exc:
        return None, str(exc)
    except (OSError, AttributeError, ValueError, TypeError, KeyError):
        return None, None
    return normalize_memory_reading(value), None


def read_memory(reader: MemoryReader | None = None) -> MemoryReading | None:
    """Return a validated exact-byte ``MemoryReading``, or None when unreadable."""
    return read_memory_diagnostic(reader)[0]


def memory_status(reader: MemoryReader | None = None) -> tuple[float, float] | None:
    """Display-friendly ``(free_gib, total_gib)`` rounded to 2 decimals, or None."""
    reading = read_memory(reader)
    if reading is None:
        return None
    return round(reading.avail_bytes / GIB, 2), round(reading.total_bytes / GIB, 2)


# --------------------------------------------------------------------------- boot identity


@dataclass(frozen=True)
class HostBoot:
    """Host boot identity used to detect leases left behind by a reboot."""
    platform: str  # "windows" | "linux" | "unknown"
    boot_id: str | None = None
    boot_time: float | None = None
    uptime_seconds: float | None = None


def _linux_boot_id(boot_id_path: Path = Path("/proc/sys/kernel/random/boot_id")) -> str | None:
    try:
        return boot_id_path.read_text(encoding="utf-8").strip() or None
    except OSError:
        return None


def host_boot_identity() -> HostBoot:
    """Return the current host's wall-clock-independent boot identity."""
    ensure_supported_platform()
    if sys.platform == "win32":
        boot_id, uptime = None, None
        try:
            import winreg

            subkey = (
                r"SYSTEM\CurrentControlSet\Control\Session Manager\Memory Management"
                r"\PrefetchParameters"
            )
            with winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE, subkey) as key:
                value, _ = winreg.QueryValueEx(key, "BootId")
            if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
                boot_id = f"win-boot-{value}"
        except (ImportError, OSError, ValueError):
            pass
        try:
            import ctypes

            k32 = ctypes.WinDLL("kernel32", use_last_error=True)
            k32.GetTickCount64.argtypes, k32.GetTickCount64.restype = [], ctypes.c_ulonglong
            uptime = round(int(k32.GetTickCount64()) / 1000.0, 3)
        except (OSError, AttributeError, TypeError, ValueError):
            pass
        return HostBoot("windows", boot_id=boot_id, uptime_seconds=uptime)
    boot_id = _linux_boot_id()
    return HostBoot("linux", boot_id=boot_id) if boot_id else HostBoot("unknown")


def _finite_float(value: object) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        num = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return num if math.isfinite(num) else None


def is_earlier_boot(record: dict, current: HostBoot | None) -> tuple[bool, str]:
    """Return ``(True, reason)`` if ``record`` is positively from an earlier host boot.

    Uses only wall-clock-independent evidence (``boot_id`` or uptime reset) so clock/NTP
    steps never evict live jobs or drop active waiters.
    """
    if current is None or not isinstance(record, dict):
        return False, ""
    rec_boot_id = record.get("boot_id")
    if isinstance(rec_boot_id, str) and rec_boot_id and current.boot_id:
        if rec_boot_id != current.boot_id:
            return True, "the host rebooted since this seat was acquired (boot_id changed)"
        return False, ""
    rec_uptime = _finite_float(record.get("uptime_seconds"))
    if rec_uptime is not None and current.uptime_seconds is not None:
        if current.uptime_seconds + 1.0 < rec_uptime:
            return True, "the host rebooted since this seat was acquired (system uptime reset)"
    return False, ""


# --------------------------------------------------------------------------- process identity


@dataclass(frozen=True)
class ProcInfo:
    """What the OS says about one pid. ``state`` is ``alive``, ``gone``, or ``unknown``."""
    state: str
    started: float | None = None
    detail: str = ""
    start_ticks: int | None = None
    boot_id: str | None = None


def process_identity(pid: object) -> ProcInfo:
    """Is ``pid`` running, and since when? Strictly read-only: never signals the process."""
    if isinstance(pid, bool):
        return ProcInfo("unknown", detail="invalid pid")
    try:
        number = int(str(pid))
    except (TypeError, ValueError):
        number = 0
    if number <= 0:
        return ProcInfo("unknown", detail="no pid recorded")
    ensure_supported_platform()
    return _identity_windows(number) if sys.platform == "win32" else _identity_posix(number)


def _identity_windows(pid: int) -> ProcInfo:
    import ctypes
    from ctypes import wintypes

    query_limited, synchronize, wait_object_0, wait_timeout = 0x1000, 0x00100000, 0x0, 0x102
    try:
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        ft_ptr = ctypes.POINTER(wintypes.FILETIME)
        for name, argtypes, restype in (
            ("OpenProcess", [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD], ctypes.c_void_p),
            ("WaitForSingleObject", [ctypes.c_void_p, wintypes.DWORD], wintypes.DWORD),
            ("GetProcessTimes", [ctypes.c_void_p, *[ft_ptr] * 4], wintypes.BOOL),
            ("CloseHandle", [ctypes.c_void_p], wintypes.BOOL),
        ):
            fn = getattr(kernel32, name)
            fn.argtypes, fn.restype = argtypes, restype

        def _times(proc_handle: object) -> tuple[float, bool] | None:
            created, exited, kernel, user = (wintypes.FILETIME() for _ in range(4))
            ok = kernel32.GetProcessTimes(
                proc_handle, ctypes.byref(created), ctypes.byref(exited),
                ctypes.byref(kernel), ctypes.byref(user),
            )
            if not ok:
                return None
            ticks = (created.dwHighDateTime << 32) | created.dwLowDateTime
            has_exited = ((exited.dwHighDateTime << 32) | exited.dwLowDateTime) != 0
            return round(ticks / 1e7 - 11644473600.0, 3), has_exited

        handle = kernel32.OpenProcess(query_limited | synchronize, False, pid)
        if not handle:
            error = ctypes.get_last_error()
            if error == 87:  # ERROR_INVALID_PARAMETER
                return ProcInfo("gone", detail="no such process")
            if error == 5:  # ERROR_ACCESS_DENIED: retry query-only without SYNCHRONIZE
                qhandle = kernel32.OpenProcess(query_limited, False, pid)
                if qhandle:
                    try:
                        times = _times(qhandle)
                        if times is not None:
                            return (
                                ProcInfo("gone", detail="process has exited")
                                if times[1] else ProcInfo("alive", times[0])
                            )
                    finally:
                        kernel32.CloseHandle(qhandle)
            return ProcInfo("unknown", detail=f"OpenProcess error {error}")
        try:
            waited = kernel32.WaitForSingleObject(handle, 0)
            if waited == wait_object_0:
                return ProcInfo("gone", detail="process has exited")
            if waited != wait_timeout:
                return ProcInfo("unknown", detail=f"WaitForSingleObject returned {waited}")
            times = _times(handle)
            if times is None:
                return ProcInfo("alive", None, "start time unreadable")
            return ProcInfo("alive", times[0])
        finally:
            kernel32.CloseHandle(handle)
    except (OSError, AttributeError, TypeError, ValueError) as exc:
        return ProcInfo("unknown", detail=f"liveness check failed: {exc}")


def _identity_posix(pid: int, *, proc_root: Path = Path("/proc")) -> ProcInfo:
    if not (proc_root / "self" / "stat").exists():
        return ProcInfo("unknown", detail="no /proc on this system")
    try:
        raw = (proc_root / str(pid) / "stat").read_text(encoding="utf-8")
    except FileNotFoundError:
        return ProcInfo("gone", detail="no such process")
    except OSError as exc:
        return ProcInfo("unknown", detail=str(exc))
    try:
        fields = raw.rsplit(")", 1)[1].split()
        if fields[0] in ("Z", "X", "x"):
            return ProcInfo("gone", detail="process has exited")
        start_ticks = int(fields[19])
        boot_id = _linux_boot_id(proc_root / "sys" / "kernel" / "random" / "boot_id")
        return ProcInfo("alive", None, "", start_ticks=start_ticks, boot_id=boot_id)
    except (IndexError, ValueError, OSError) as exc:
        return ProcInfo("alive", None, f"start time unreadable: {exc}")


IdentityFn = Callable[[object], ProcInfo]


def judge_process(
    pid: object, started: object, identity_fn: IdentityFn = process_identity, *,
    start_ticks: object = None, boot_id: str | None = None,
) -> tuple[str, str]:
    """Return ``("live" | "gone" | "unknown", reason)``; ``gone`` requires positive evidence."""
    info = identity_fn(pid)
    if info.state == "gone":
        return "gone", f"process {pid} is gone ({info.detail})"
    if info.state != "alive":
        return "unknown", f"cannot tell whether process {pid} is running ({info.detail})"
    running = f"process {pid} is running"

    # Linux (boot_id, start_ticks) path: immune to wall-clock / NTP jumps.
    if start_ticks is not None or info.start_ticks is not None:
        if boot_id and info.boot_id and boot_id != info.boot_id:
            return "gone", f"host rebooted since process {pid} started (boot_id changed)"
        if start_ticks is None or info.start_ticks is None:
            return "unknown", f"{running} but start ticks cannot be compared"
        try:
            rec_ticks = int(start_ticks)
        except (TypeError, ValueError):
            return "unknown", f"{running} but recorded start ticks are invalid"
        if int(info.start_ticks) != rec_ticks:
            return "gone", f"process {pid} is a different program now (start ticks changed)"
        return "live", running

    # Windows / wall-epoch FILETIME start-time path.
    recorded = _finite_float(started)
    if recorded is None:
        return "unknown", f"{running} but no start time was recorded to compare"
    if info.started is None:
        return "unknown", f"{running} but its start time cannot be read"
    if abs(info.started - recorded) > START_TOLERANCE_SECONDS:
        return "gone", f"process {pid} is a different program now (its start time changed)"
    return "live", running


# --------------------------------------------------------------------------- process listing


def top_processes(n: int = 5, run_fn: Callable | None = None) -> list[tuple[str, float, int]]:
    """Top ``n`` programs by RSS: ``[(name, gib, count)]``, biggest first. Never raises."""
    if n <= 0 or (run_fn is None and sys.platform == "darwin"):
        return []
    use_windows = sys.platform == "win32"
    tasklist = os.path.join(os.environ.get("SystemRoot", r"C:\Windows"), "System32", "tasklist.exe")
    argv = [tasklist, "/fo", "csv", "/nh"] if use_windows else ["ps", "-eo", "comm=,rss="]

    def _run_default(cmd: list[str], timeout: float) -> subprocess.CompletedProcess:
        return subprocess.run(
            cmd, stdin=subprocess.DEVNULL, capture_output=True, text=True,
            encoding="oem" if use_windows else "utf-8", errors="replace",
            timeout=timeout, check=False,
        )

    try:
        proc = (run_fn or _run_default)(argv, timeout=TASKLIST_TIMEOUT_SECONDS)
    except (OSError, ValueError, subprocess.SubprocessError):
        return []
    if getattr(proc, "returncode", None) != 0:
        return []
    stdout = str(getattr(proc, "stdout", "") or "")
    totals: dict[str, list[float]] = {}
    try:
        rows: Iterator[tuple[str, str]] = (
            (row[0].strip(), "".join(ch for ch in row[4] if ch.isdigit()))
            for row in csv.reader(io.StringIO(stdout))
            if len(row) >= 5
        ) if use_windows else (
            (parts[0].strip(), parts[1].strip())
            for line in stdout.splitlines()
            if len(parts := line.rsplit(None, 1)) == 2
        )
        for name, kb_text in rows:
            if name and kb_text.isdigit():
                slot = totals.setdefault(name, [0.0, 0])
                slot[0] += int(kb_text) * 1024 / GIB  # KB -> GiB
                slot[1] += 1
    except csv.Error:
        return []
    ranked = sorted(totals.items(), key=lambda item: (-item[1][0], item[0].casefold()))
    return [(name, round(size, 2), int(count)) for name, (size, count) in ranked[:n]]
