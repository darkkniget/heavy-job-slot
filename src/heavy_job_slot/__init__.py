"""heavy-job-slot: single-host admission gate for memory-heavy jobs."""

from __future__ import annotations

from heavy_job_slot._platform import (
    GIB, HostBoot, MemoryReading, ProcInfo, UnsupportedPlatformError,
    host_boot_identity, judge_process, memory_status, process_identity,
    read_memory, top_processes,
)
from heavy_job_slot._state import ENV_DIR, default_dir
from heavy_job_slot.cli import build_parser, format_status, main, run
from heavy_job_slot.core import (
    CONFIG_NAME, DEFAULT_FIRST_SEAT_MIN_FREE_BYTES, DEFAULT_FIRST_SEAT_MIN_FREE_GIB,
    DEFAULT_LAUNCH_TIMEOUT_MINUTES, DEFAULT_LOCK_TTL_MINUTES, DEFAULT_MAX_HOLDERS,
    DEFAULT_SECOND_SEAT_MIN_FREE_BYTES, DEFAULT_SECOND_SEAT_MIN_FREE_GIB,
    DEFAULT_WAITER_TTL_MINUTES, DRAIN_NAME, ENV_LAUNCH_TIMEOUT_MINUTES, EXIT_CANNOT_CHECK,
    EXIT_NOT_HOLDER, EXIT_OK, EXIT_USAGE, EXIT_WAIT_BUSY, EXIT_WAIT_MEMORY, LOCK_NAME,
    MAX_NAME, MAX_SEATS, MUTEX_NAME, SEAT2_NAME, SEAT_NAMES, WAITERS_NAME,
    AcquireResult, ActionResult, SeatEval, SlotConfig, acquire, drain, load_config,
    read_drain, read_max, read_seats, read_slot, release, repair_queue, resume,
    slot_state, status,
)

__version__ = "0.4.2"

__all__ = [
    "__version__", "GIB", "ENV_DIR", "LOCK_NAME", "SEAT2_NAME", "SEAT_NAMES", "MAX_NAME",
    "DRAIN_NAME", "CONFIG_NAME", "MUTEX_NAME", "WAITERS_NAME", "MAX_SEATS",
    "DEFAULT_MAX_HOLDERS", "DEFAULT_FIRST_SEAT_MIN_FREE_GIB",
    "DEFAULT_SECOND_SEAT_MIN_FREE_GIB", "DEFAULT_FIRST_SEAT_MIN_FREE_BYTES",
    "DEFAULT_SECOND_SEAT_MIN_FREE_BYTES", "DEFAULT_LOCK_TTL_MINUTES",
    "DEFAULT_WAITER_TTL_MINUTES", "DEFAULT_LAUNCH_TIMEOUT_MINUTES",
    "ENV_LAUNCH_TIMEOUT_MINUTES", "EXIT_OK", "EXIT_NOT_HOLDER", "EXIT_USAGE",
    "EXIT_WAIT_BUSY", "EXIT_WAIT_MEMORY", "EXIT_CANNOT_CHECK", "SlotConfig",
    "AcquireResult", "ActionResult", "SeatEval", "MemoryReading", "HostBoot", "ProcInfo",
    "UnsupportedPlatformError", "default_dir", "load_config", "read_max", "read_drain",
    "read_slot", "read_seats", "slot_state", "acquire", "release", "repair_queue", "drain",
    "resume", "status", "run", "format_status", "build_parser", "main", "read_memory",
    "memory_status", "top_processes", "process_identity", "judge_process",
    "host_boot_identity",
]
