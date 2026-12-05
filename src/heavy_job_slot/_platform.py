"""Platform probes: exact-byte memory, Linux cgroup v2, boot identity, read-only process liveness."""

from __future__ import annotations

import csv
import io
import math
import os
import subprocess
import sys
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

GIB = 1024**3
START_TOLERANCE_SECONDS = 1.0
TASKLIST_TIMEOUT_SECONDS = 20

MSG_MACOS_UNSUPPORTED = (
    "macOS is not supported yet. heavy-job-slot currently supports Windows and Linux "
    "(macOS support is planned for a future release)."
)


class UnsupportedPlatformError(NotImplementedError):
    """Raised when running default platform probes on an unsupported OS (such as macOS)."""


class MemoryProbeError(ValueError):
    """Raised when a platform memory probe detects an unsupported or unresolvable memory-limit topology."""


def ensure_supported_platform() -> None:
    if sys.platform == "darwin":
        raise UnsupportedPlatformError(MSG_MACOS_UNSUPPORTED)


# --------------------------------------------------------------------------- memory


@dataclass(frozen=True)
class MemoryReading:
    """Exact-byte memory snapshot from the OS (plus optional Windows commit or Linux cgroup data)."""

    avail_bytes: int
    total_bytes: int
    commit_avail_bytes: int | None = None
    commit_total_bytes: int | None = None
    cgroup_avail_bytes: int | None = None
    cgroup_limit_bytes: int | None = None


def _valid_int_bytes(value: object) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    if value < 0:
        return None
    return value


def normalize_memory_reading(value: object) -> MemoryReading | None:
    """Validate and normalize a MemoryReading or ``(avail_bytes, total_bytes)`` pair. Never raises."""
    if value is None:
        return None
    if isinstance(value, MemoryReading):
        avail = _valid_int_bytes(value.avail_bytes)
        total = _valid_int_bytes(value.total_bytes)
        if avail is None or total is None or total <= 0 or avail > total:
            return None
        commit_avail = None if value.commit_avail_bytes is None else _valid_int_bytes(value.commit_avail_bytes)
        commit_total = None if value.commit_total_bytes is None else _valid_int_bytes(value.commit_total_bytes)
        cgroup_avail = None if value.cgroup_avail_bytes is None else _valid_int_bytes(value.cgroup_avail_bytes)
        cgroup_limit = None if value.cgroup_limit_bytes is None else _valid_int_bytes(value.cgroup_limit_bytes)
        if value.commit_avail_bytes is not None and commit_avail is None:
            return None
        if value.commit_total_bytes is not None and commit_total is None:
            return None
        if value.cgroup_avail_bytes is not None and cgroup_avail is None:
            return None
        if value.cgroup_limit_bytes is not None and cgroup_limit is None:
            return None
        return MemoryReading(
            avail_bytes=avail,
            total_bytes=total,
            commit_avail_bytes=commit_avail,
            commit_total_bytes=commit_total,
            cgroup_avail_bytes=cgroup_avail,
            cgroup_limit_bytes=cgroup_limit,
        )
    if isinstance(value, (tuple, list)) and len(value) == 2:
        avail = _valid_int_bytes(value[0])
        total = _valid_int_bytes(value[1])
        if avail is None or total is None or total <= 0 or avail > total:
            return None
        return MemoryReading(avail_bytes=avail, total_bytes=total)
    return None


def _windows_memory_reading() -> MemoryReading:
    import ctypes
    from ctypes import wintypes

    class MEMORYSTATUSEX(ctypes.Structure):
        _fields_ = [
            ("dwLength", wintypes.DWORD),
            ("dwMemoryLoad", wintypes.DWORD),
            ("ullTotalPhys", ctypes.c_ulonglong),
            ("ullAvailPhys", ctypes.c_ulonglong),
            ("ullTotalPageFile", ctypes.c_ulonglong),
            ("ullAvailPageFile", ctypes.c_ulonglong),
            ("ullTotalVirtual", ctypes.c_ulonglong),
            ("ullAvailVirtual", ctypes.c_ulonglong),
            ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
        ]

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.GlobalMemoryStatusEx.argtypes = [ctypes.POINTER(MEMORYSTATUSEX)]
    kernel32.GlobalMemoryStatusEx.restype = wintypes.BOOL

    status = MEMORYSTATUSEX()
    status.dwLength = ctypes.sizeof(MEMORYSTATUSEX)
    if not kernel32.GlobalMemoryStatusEx(ctypes.byref(status)):
        err = ctypes.get_last_error()
        raise OSError(f"GlobalMemoryStatusEx failed (error {err})")
    return MemoryReading(
        avail_bytes=int(status.ullAvailPhys),
        total_bytes=int(status.ullTotalPhys),
        commit_avail_bytes=int(status.ullAvailPageFile),
        commit_total_bytes=int(status.ullTotalPageFile),
    )


def _proc_meminfo_bytes(meminfo_path: Path = Path("/proc/meminfo")) -> tuple[int, int]:
    """Parse MemAvailable and MemTotal in exact bytes from ``/proc/meminfo``."""
    avail: int | None = None
    total: int | None = None
    for line in meminfo_path.read_text(encoding="utf-8").splitlines():
        name, sep, rest = line.partition(":")
        if not sep:
            continue
        key = name.strip()
        if key not in ("MemAvailable", "MemTotal"):
            continue
        parts = rest.split()
        if not parts:
            continue
        value_bytes = int(parts[0]) * 1024  # kB -> bytes
        if key == "MemAvailable":
            avail = value_bytes
        else:
            total = value_bytes
        if avail is not None and total is not None:
            break
    if avail is None or total is None:
        raise KeyError("MemAvailable or MemTotal missing from /proc/meminfo")
    return avail, total


def _unescape_mountinfo_path(raw: str) -> str:
    return raw.replace(r"\040", " ").replace(r"\011", "\t").replace(r"\012", "\n").replace(r"\134", "\\")


def _parse_cgroup_path(raw: str) -> list[str] | None:
    """Parse an absolute POSIX cgroup path into clean path segments, rejecting ``.`` / ``..``."""
    cleaned = raw.strip()
    if not cleaned.startswith("/"):
        return None
    parts = [p for p in cleaned.split("/") if p]
    if any(p in (".", "..") for p in parts):
        return None
    return parts


def _find_cgroup_v2_mounts(
    mountinfo_path: Path = Path("/proc/self/mountinfo"),
) -> tuple[list[tuple[list[str] | None, Path]], bool]:
    """Return ``(mounts, mountinfo_present)`` of ``(mount_root_parts, mount_point)`` for cgroup2 mounts."""
    try:
        text = mountinfo_path.read_text(encoding="utf-8")
    except OSError:
        return [], False
    mounts: list[tuple[list[str] | None, Path]] = []
    for line in text.splitlines():
        left, sep, right = line.partition(" - ")
        if not sep:
            continue
        rfields = right.split()
        if not rfields or rfields[0] != "cgroup2":
            continue
        lfields = left.split()
        if len(lfields) >= 5:
            root_parts = _parse_cgroup_path(_unescape_mountinfo_path(lfields[3]))
            mount_point = Path(_unescape_mountinfo_path(lfields[4]))
            mounts.append((root_parts, mount_point))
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
            parsed = _parse_cgroup_path(raw_path)
            if parsed is None:
                raise MemoryProbeError(f"Invalid Linux cgroup v2 path in {proc_self_cgroup}: {raw_path!r}.")
            v2_parts = parsed
            continue
        controllers = [c.strip() for c in controllers_raw.split(",") if c.strip()]
        if "memory" in controllers:
            v1_memory_path = raw_path.strip() or "/"
    return v2_parts, v1_memory_path


def _read_process_cgroup_v2_path(proc_self_cgroup: Path = Path("/proc/self/cgroup")) -> list[str] | None:
    """Return the process's cgroup v2 membership segments from ``0::<path>``, or None if not present."""
    v2_parts, _v1_memory = _read_process_cgroup_membership(proc_self_cgroup)
    return v2_parts


def _resolve_cgroup_v2_chain(
    cgroup_root: Path | None = None,
    proc_self_cgroup: Path = Path("/proc/self/cgroup"),
    proc_self_mountinfo: Path = Path("/proc/self/mountinfo"),
    default_root: Path = Path("/sys/fs/cgroup"),
) -> tuple[list[Path], bool]:
    """Return ``(chain_leaf_to_mount, mapping_established)`` for this process's cgroup v2 hierarchy.

    Maps the process's cgroup2 membership through the matching mount's ``mount_root`` (mountinfo
    field 4) before walking ancestors up to the mount point. Raises ``MemoryProbeError`` for
    unsupported cgroup v1 memory controllers or unresolvable cgroup v2 mount topologies so callers
    fail closed with an actionable diagnostic rather than silently falling back to host RAM.
    """
    cgroup_parts, v1_memory_path = _read_process_cgroup_membership(proc_self_cgroup)
    if v1_memory_path is not None:
        raise MemoryProbeError(
            f"Linux cgroup v1 memory controller detected ({v1_memory_path}), which is not supported in 0.x; "
            "refusing admission rather than falling back to host RAM. "
            "Run on a host or container using cgroup v2."
        )
    if cgroup_root is not None:
        mount_point = cgroup_root
        mount_root_parts: list[str] = []
        established = cgroup_parts is not None
        rel_parts = list(cgroup_parts) if cgroup_parts is not None else []
    else:
        mounts, mountinfo_present = _find_cgroup_v2_mounts(proc_self_mountinfo)
        if cgroup_parts is None:
            if not mounts:
                return [], False
            mount_point = mounts[0][1]
            rel_parts = []
            established = False
        else:
            cgroup_path_str = "/" + "/".join(cgroup_parts)
            if not mountinfo_present:
                raise MemoryProbeError(
                    f"Process belongs to Linux cgroup v2 ({cgroup_path_str}), but {proc_self_mountinfo} is absent "
                    "or unreadable so no cgroup2 mount can be verified; refusing admission rather than falling back "
                    "to host RAM. Expose a matching cgroup2 mount or run heavy-slot in the appropriate cgroup/mount "
                    "namespace."
                )
            if not mounts:
                raise MemoryProbeError(
                    f"Process belongs to Linux cgroup v2 ({cgroup_path_str}), but no cgroup2 mount is visible "
                    f"in {proc_self_mountinfo}; refusing admission rather than falling back to host RAM. "
                    "Expose a matching cgroup2 mount or run heavy-slot in the appropriate cgroup/mount namespace."
                )
            matching = [
                (root_parts, mp)
                for root_parts, mp in mounts
                if root_parts is not None and cgroup_parts[: len(root_parts)] == root_parts
            ]
            if not matching:
                raise MemoryProbeError(
                    f"No cgroup2 mount in {proc_self_mountinfo} covers process cgroup path {cgroup_path_str}; "
                    "refusing admission because memory limits cannot be verified. "
                    "Expose a matching cgroup2 mount or run heavy-slot in the appropriate cgroup/mount namespace."
                )
            # Prefer the mount with the shortest mount_root so the widest ancestor chain is inspected.
            mount_root_parts, mount_point = min(matching, key=lambda item: len(item[0]))
            rel_parts = cgroup_parts[len(mount_root_parts) :]
            established = True

    chain: list[Path] = []
    cur = mount_point
    for part in rel_parts:
        cur = cur / part
    while True:
        chain.append(cur)
        if cur == mount_point:
            break
        cur = cur.parent
    return chain, established


def _cgroup_v2_memory_bytes(
    cgroup_root: Path | None = Path("/sys/fs/cgroup"),
    proc_self_cgroup: Path = Path("/proc/self/cgroup"),
    proc_self_mountinfo: Path = Path("/proc/self/mountinfo"),
) -> tuple[int, int] | None:
    """Return the tightest conservative ``(avail_bytes, limit_bytes)`` across mapped cgroup v2 ancestors.

    Uses raw headroom ``max(0, memory.max - memory.current)`` (without adding reclaimable cache from
    ``memory.stat``) so admission never exceeds the real cgroup memory limit. Raises ``OSError`` or
    ``ValueError`` when an established leaf mapping or detected memory limit cannot be read reliably,
    causing callers to fail closed rather than falling back to host RAM.
    """
    chain, established = _resolve_cgroup_v2_chain(
        cgroup_root=cgroup_root,
        proc_self_cgroup=proc_self_cgroup,
        proc_self_mountinfo=proc_self_mountinfo,
    )
    if not chain:
        return None
    if established:
        leaf = chain[0]
        if not leaf.is_dir():
            raise MemoryProbeError(
                f"Mapped Linux cgroup v2 leaf directory does not exist ({leaf}); refusing admission because "
                "memory limits cannot be verified. Expose a matching cgroup2 mount or run heavy-slot in the "
                "appropriate cgroup/mount namespace."
            )
        # Verify the mapped leaf directory is actually readable.
        try:
            os.listdir(leaf)
        except OSError as exc:
            raise MemoryProbeError(
                f"Mapped Linux cgroup v2 leaf directory is unreadable ({leaf}: {exc}); refusing admission because "
                "memory limits cannot be verified. Expose a matching cgroup2 mount or run heavy-slot in the "
                "appropriate cgroup/mount namespace."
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
        if best_avail is None or avail < best_avail:
            best_avail = avail
        if best_limit is None or limit < best_limit:
            best_limit = limit

    if best_avail is None or best_limit is None:
        return None
    return best_avail, best_limit


def _linux_memory_reading(
    meminfo_path: Path = Path("/proc/meminfo"),
    cgroup_root: Path | None = None,
    proc_self_cgroup: Path = Path("/proc/self/cgroup"),
    proc_self_mountinfo: Path = Path("/proc/self/mountinfo"),
) -> MemoryReading:
    host_avail, host_total = _proc_meminfo_bytes(meminfo_path)
    cgroup = _cgroup_v2_memory_bytes(
        cgroup_root=cgroup_root,
        proc_self_cgroup=proc_self_cgroup,
        proc_self_mountinfo=proc_self_mountinfo,
    )
    if cgroup is not None:
        cg_avail, cg_limit = cgroup
        return MemoryReading(
            avail_bytes=min(host_avail, cg_avail),
            total_bytes=min(host_total, cg_limit),
            cgroup_avail_bytes=cg_avail,
            cgroup_limit_bytes=cg_limit,
        )
    return MemoryReading(avail_bytes=host_avail, total_bytes=host_total)


def _default_memory_reader() -> MemoryReading | None:
    ensure_supported_platform()
    if sys.platform == "win32":
        return _windows_memory_reading()
    if Path("/proc/meminfo").exists():
        return _linux_memory_reading()
    return None


MemoryReader = Callable[[], MemoryReading | tuple[int, int] | None]


def read_memory_diagnostic(reader: MemoryReader | None = None) -> tuple[MemoryReading | None, str | None]:
    """Return ``(validated_reading, diagnostic_error)``.

    Raises ``UnsupportedPlatformError`` when using the default reader on macOS.
    """
    fn = reader if reader is not None else _default_memory_reader
    try:
        value = fn()
    except UnsupportedPlatformError:
        raise
    except MemoryProbeError as exc:
        return None, str(exc)
    except (OSError, AttributeError, ValueError, TypeError, KeyError):
        return None, None
    return normalize_memory_reading(value), None


def read_memory(reader: MemoryReader | None = None) -> MemoryReading | None:
    """Return a validated exact-byte ``MemoryReading``, or None when unreadable.

    Raises ``UnsupportedPlatformError`` when using the default reader on macOS.
    """
    reading, _err = read_memory_diagnostic(reader)
    return reading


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
        value = boot_id_path.read_text(encoding="utf-8").strip()
        return value or None
    except OSError:
        return None


def _windows_boot_id() -> str | None:
    """Read Windows' wall-clock-independent monotonic boot counter when available."""
    try:
        import winreg

        key_path = r"SYSTEM\CurrentControlSet\Control\Session Manager\Memory Management\PrefetchParameters"
        with winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE, key_path) as key:
            value, _reg_type = winreg.QueryValueEx(key, "BootId")
        if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
            return f"win-boot-{value}"
    except (ImportError, OSError, ValueError):
        return None
    return None


def _windows_uptime_seconds() -> float | None:
    import ctypes

    try:
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.GetTickCount64.argtypes = []
        kernel32.GetTickCount64.restype = ctypes.c_ulonglong
        return round(int(kernel32.GetTickCount64()) / 1000.0, 3)
    except (OSError, AttributeError, TypeError, ValueError):
        return None


def host_boot_identity() -> HostBoot:
    """Return the current host's wall-clock-independent boot identity."""
    ensure_supported_platform()
    if sys.platform == "win32":
        boot_id = _windows_boot_id()
        uptime = _windows_uptime_seconds()
        return HostBoot("windows", boot_id=boot_id, uptime_seconds=uptime)
    boot_id = _linux_boot_id()
    if boot_id:
        return HostBoot("linux", boot_id=boot_id)
    return HostBoot("unknown")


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

    Uses only wall-clock-independent evidence (``boot_id`` change or monotonic ``uptime_seconds``
    reset). Matching trusted ``boot_id`` values are positive same-boot evidence and never fall
    through to uptime comparisons. Never decides reboot from ``wall_time - uptime``, so clock/NTP
    steps cannot evict live jobs or drop active waiters.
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


# --------------------------------------------------------------------------- process identity (read-only)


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
        return ProcInfo("unknown", detail="no pid recorded")
    if number <= 0:
        return ProcInfo("unknown", detail="no pid recorded")
    ensure_supported_platform()
    if sys.platform == "win32":
        return _identity_windows(number)
    return _identity_posix(number)


def _filetime_to_epoch(ft: object) -> float:
    ticks = (ft.dwHighDateTime << 32) | ft.dwLowDateTime
    return round(ticks / 1e7 - 11644473600.0, 3)


def _identity_windows(pid: int) -> ProcInfo:
    import ctypes
    from ctypes import wintypes

    process_query_limited_information = 0x1000
    synchronize = 0x00100000
    wait_object_0 = 0x0
    wait_timeout = 0x102
    error_access_denied = 5
    error_invalid_parameter = 87
    try:
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
        kernel32.OpenProcess.restype = ctypes.c_void_p
        kernel32.WaitForSingleObject.argtypes = [ctypes.c_void_p, wintypes.DWORD]
        kernel32.WaitForSingleObject.restype = wintypes.DWORD
        filetime_p = ctypes.POINTER(wintypes.FILETIME)
        kernel32.GetProcessTimes.argtypes = [ctypes.c_void_p, filetime_p, filetime_p, filetime_p, filetime_p]
        kernel32.GetProcessTimes.restype = wintypes.BOOL
        kernel32.CloseHandle.argtypes = [ctypes.c_void_p]
        kernel32.CloseHandle.restype = wintypes.BOOL

        handle = kernel32.OpenProcess(process_query_limited_information | synchronize, False, pid)
        if not handle:
            error = ctypes.get_last_error()
            if error == error_invalid_parameter:
                return ProcInfo("gone", detail="no such process")
            if error == error_access_denied:
                # Fallback: query-only handle without SYNCHRONIZE
                qhandle = kernel32.OpenProcess(process_query_limited_information, False, pid)
                if qhandle:
                    try:
                        created, exited, kernel, user = (wintypes.FILETIME() for _ in range(4))
                        if kernel32.GetProcessTimes(
                            qhandle, ctypes.byref(created), ctypes.byref(exited),
                            ctypes.byref(kernel), ctypes.byref(user),
                        ):
                            if (exited.dwHighDateTime << 32) | exited.dwLowDateTime != 0:
                                return ProcInfo("gone", detail="process has exited")
                            return ProcInfo("alive", _filetime_to_epoch(created))
                    finally:
                        kernel32.CloseHandle(qhandle)
            return ProcInfo("unknown", detail=f"OpenProcess error {error}")
        try:
            waited = kernel32.WaitForSingleObject(handle, 0)
            if waited == wait_object_0:
                return ProcInfo("gone", detail="process has exited")
            if waited != wait_timeout:
                return ProcInfo("unknown", detail=f"WaitForSingleObject returned {waited}")
            created, exited, kernel, user = (wintypes.FILETIME() for _ in range(4))
            if not kernel32.GetProcessTimes(
                handle, ctypes.byref(created), ctypes.byref(exited),
                ctypes.byref(kernel), ctypes.byref(user),
            ):
                return ProcInfo("alive", None, "start time unreadable")
            return ProcInfo("alive", _filetime_to_epoch(created))
        finally:
            kernel32.CloseHandle(handle)
    except (OSError, AttributeError, TypeError, ValueError) as exc:
        return ProcInfo("unknown", detail=f"liveness check failed: {exc}")


def _identity_posix(
    pid: int,
    *,
    proc_root: Path = Path("/proc"),
) -> ProcInfo:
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
        return ProcInfo("alive", started=None, detail="", start_ticks=start_ticks, boot_id=boot_id)
    except (IndexError, ValueError, OSError) as exc:
        return ProcInfo("alive", None, f"start time unreadable: {exc}")


IdentityFn = Callable[[object], ProcInfo]


def judge_process(
    pid: object,
    started: object,
    identity_fn: IdentityFn = process_identity,
    *,
    start_ticks: object = None,
    boot_id: str | None = None,
) -> tuple[str, str]:
    """Return ``("live" | "gone" | "unknown", plain-English reason)`` for one recorded process.

    ``gone`` requires positive evidence: the OS reports no such process / exited, host boot_id
    changed, or the PID's start identity differs (PID was reused).
    """
    info = identity_fn(pid)
    if info.state == "gone":
        return "gone", f"process {pid} is gone ({info.detail})"
    if info.state != "alive":
        return "unknown", f"cannot tell whether process {pid} is running ({info.detail})"

    # Linux (boot_id, start_ticks) path: immune to wall-clock / NTP jumps.
    if start_ticks is not None or info.start_ticks is not None:
        if boot_id and info.boot_id and boot_id != info.boot_id:
            return "gone", f"host rebooted since process {pid} started (boot_id changed)"
        if start_ticks is None or info.start_ticks is None:
            return "unknown", f"process {pid} is running but start ticks cannot be compared"
        try:
            rec_ticks = int(start_ticks)
        except (TypeError, ValueError):
            return "unknown", f"process {pid} is running but recorded start ticks are invalid"
        if int(info.start_ticks) != rec_ticks:
            return "gone", f"process {pid} is a different program now (start ticks changed)"
        return "live", f"process {pid} is running"

    # Windows / wall-epoch FILETIME start-time path.
    recorded = _finite_float(started)
    if recorded is None:
        return "unknown", f"process {pid} is running but no start time was recorded to compare"
    if info.started is None:
        return "unknown", f"process {pid} is running but its start time cannot be read"
    if abs(info.started - recorded) > START_TOLERANCE_SECONDS:
        return "gone", f"process {pid} is a different program now (its start time changed)"
    return "live", f"process {pid} is running"


# --------------------------------------------------------------------------- optional process listing


def _tasklist_path() -> str:
    return os.path.join(os.environ.get("SystemRoot", r"C:\Windows"), "System32", "tasklist.exe")


def _run_diagnostic(argv: list[str], timeout: float | None = None) -> subprocess.CompletedProcess:
    encoding = "oem" if sys.platform == "win32" else "utf-8"
    return subprocess.run(
        argv,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        encoding=encoding,
        errors="replace",
        timeout=timeout,
        check=False,
    )


def top_processes(n: int = 5, run_fn: Callable | None = None) -> list[tuple[str, float, int]]:
    """Top ``n`` programs by RSS memory: ``[(name, gib, count)]``, biggest first. Optional diagnostic; never raises."""
    if n <= 0:
        return []
    use_windows = sys.platform == "win32"
    if run_fn is None and sys.platform == "darwin":
        return []
    runner = run_fn or _run_diagnostic
    argv = [_tasklist_path(), "/fo", "csv", "/nh"] if use_windows else ["ps", "-eo", "comm=,rss="]
    try:
        proc = runner(argv, timeout=TASKLIST_TIMEOUT_SECONDS)
    except (OSError, ValueError, subprocess.SubprocessError):
        return []
    if getattr(proc, "returncode", None) != 0:
        return []
    stdout = str(getattr(proc, "stdout", "") or "")
    totals: dict[str, list[float]] = {}
    if use_windows:
        try:
            for row in csv.reader(io.StringIO(stdout)):
                if len(row) < 5:
                    continue
                digits = "".join(ch for ch in row[4] if ch.isdigit())
                name = row[0].strip()
                if not digits or not name:
                    continue
                slot = totals.setdefault(name, [0.0, 0])
                slot[0] += int(digits) * 1024 / GIB  # KB -> GiB
                slot[1] += 1
        except csv.Error:
            return []
    else:
        for line in stdout.splitlines():
            parts = line.rsplit(None, 1)
            if len(parts) != 2:
                continue
            name, kb_text = parts[0].strip(), parts[1].strip()
            if not name or not kb_text.isdigit():
                continue
            slot = totals.setdefault(name, [0.0, 0])
            slot[0] += int(kb_text) * 1024 / GIB  # KB -> GiB
            slot[1] += 1
    ranked = sorted(totals.items(), key=lambda item: (-item[1][0], item[0].casefold()))
    return [(name, round(size, 2), int(count)) for name, (size, count) in ranked[:n]]
