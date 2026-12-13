# Changelog

All notable changes to `heavy-job-slot` are documented in this file.

## 0.4.2 (unreleased)

### Changed
- **Smaller source, same behavior:** The package source is about 22% shorter (3,526 to 2,744 lines in
  `src/heavy_job_slot/`). Every command, flag, exit code, message, state-file format and public name is unchanged.

### Tests
- Added 26 regression tests that pin the 0.4.1 behavior the smaller source must keep: lock and unlock error
  handling, atomic replace and directory sync order for state files and queue repair, drain and repair error
  precedence, waiter order with odd clock values, low-memory messages, CLI help order and recovery commands.

## 0.4.1 (unreleased)

### Fixed
- **Linux cgroup v2 mount verification:** When `/proc/self/cgroup` reports cgroup v2 membership, require a verified matching `cgroup2` mount from `/proc/self/mountinfo`; an absent, unreadable, or masked mountinfo now refuses with exit `77` and mount/namespace guidance rather than trusting an unverified `/sys/fs/cgroup` directory tree. Host-RAM fallback remains only for topologies verified to have no memory controller.
- **Unverified launch reservation recovery guidance:** Keep orphaned launch reservations with persistently `unknown` wrapper identity held indefinitely, and once past the launch warning threshold print the exact lease-based `heavy-slot release` command—conditional on independently confirming both wrapper and job are stopped—in both `status` and same-agent refusals (as well as full-seat refusals).
- **POSIX PTY test readiness:** Keep the parent's slave PTY file descriptor open through the readiness handshake and retry transient `EIO` until readiness or child exit in the Linux PTY Ctrl+C tests.

### Documentation
- Added Known Limits entries in `README.md` covering queue compaction with legacy leases, the narrow POSIX pre-fork Ctrl+C window, Windows PowerShell 5.1 quoting with double quotes in agent names, `repair-queue` read timeouts and sync errors, drain headline precedence in `status`, and extreme-length integer config values.

## 0.4.0 (unreleased)

Version bumped from `0.3.0` to `0.4.0` because orphaned launch reservations (`launching: true` without `child_pid`) no longer auto-reclaim on timeout; they stay held until host reboot or manual lease-based release so an unrecorded live child can never be double-admitted.

### Changed
- **Ambiguous launch reservations never auto-reclaim on timeout:** When a wrapper exits before recording `child_pid`, the seat stays held until positive host reboot or the printed manual `heavy-slot release` command is run. `launch_timeout_minutes` (default 5 minutes) now acts as a warning threshold evaluated with one shared in-lock monotonic deadline across `acquire`, `drain`, and `status`, surfacing the exact lease-based release command in `status` and blocked `acquire` messages.
- **Linux cgroup v1 and unmapped v2 mounts fail closed with diagnostics:** Refuses Linux cgroup v1 memory controllers ("not supported in 0.x"), cgroup v2 membership with zero `cgroup2` mounts, and `cgroup2` mounts whose root does not cover process membership with actionable mount/namespace guidance; `status` reports the same reason with `admissions_blocked: true` and leads with `BLOCKED`. Hosts without a memory controller continue using host RAM.
- **Recovery command formatting:** Always includes the resolved effective `--dir` (even when matching `HEAVY_SLOT_DIR`), uses literal OS-appropriate shell quoting (no `$` expansion), and inserts `--` before positional operands.
- **`status` leads with `BLOCKED` even when a seat is held:** Damaged queues, invalid config files/environment variables, unreadable seats, and memory/cgroup probe failures always lead with `BLOCKED` (showing active seat occupancy too) and name the exact repair command, config file path, or environment variable to fix.
- **README single-account scope & Known Limits:** Documented plainly that 0.x supports one OS user account per state folder and added a concise `Known Limits` section.

### Fixed
- **Queue repair single-read durability:** `heavy-slot repair-queue` reads `heavy-slot.waiters.json` bytes once under the mutex, validates those exact bytes before backing up or unlinking, returns exit `77` with zero changes on I/O errors, and syncs the parent directory after the backup rename before removing the damaged live file.
- **POSIX Ctrl+C double delivery:** Unified startup-queued and steady-state signal delivery in `heavy-slot run` using actual controlling-terminal foreground-group membership (`/dev/tty` + `tcgetpgrp`, not `isatty()`), preventing double `SIGINT` during startup or when stdio streams are redirected, and documented pre-child `SIGINT` behavior.
- **Waiter sequence boundary at `MAX_SEQ`:** Compact live waiter sequence numbers in strict FIFO order under the lock before allocating at `next_seq >= MAX_SEQ`, preserving both `waiter_id` and legacy sequence-based (`orig_seq`) reconciliation identity so written queues always pass validation.

## 0.3.0 (unreleased)

Version bumped from `0.2.0` to `0.3.0` because `heavy-slot run` on POSIX changed its default process-session behavior so wrapped commands remain in the caller's terminal session (`/dev/tty` and foreground Ctrl+C work as expected), with `--isolate-session` added as an explicit opt-in.

### Added
- `heavy-slot repair-queue` command (and `repair_queue()` API) to safely back up a damaged `heavy-slot.waiters.json` next to it with a timestamp and reset to an empty queue while leaving valid queues untouched.
- Configurable launch reservation timeout (`HEAVY_SLOT_LAUNCH_TIMEOUT_MINUTES` / `launch_timeout_minutes`, default 5 minutes) for orphaned launch reservations lacking reliable `boot_id` evidence.
- Explicit `--isolate-session` opt-in flag on `heavy-slot run` (and `isolate_session=True` API parameter) for POSIX session isolation.

### Changed
- **POSIX `run` default session behavior:** `heavy-slot run` no longer starts a new session (`start_new_session=True`) by default on POSIX, preserving `/dev/tty` and direct terminal Ctrl+C delivery to foreground commands and their workers (without double-sending `SIGINT`).
- **Linux cgroup v2 headroom:** maps `/proc/self/cgroup` through the matching `cgroup2` mount-root (mountinfo field 4), fails closed if the mapped leaf is missing/unreadable, and uses conservative raw headroom `max(0, memory.max - memory.current)` without adding reclaimable cache.

### Fixed
- Sample host boot identity, Windows uptime, and monotonic clocks **inside** the state mutex in `acquire`, `drain`, and `status`, and treat matching `boot_id` values as positive same-boot evidence so stale pre-lock samples can never evict live seats, falsely report `drained: true`, or drop newer waiters.
- Preserve committed lease IDs and emit a warning (exit `0`) even if mutex unlock/close raises after the seat is written.
- Persist consumed waiter identity (`waiter_id` / `seq` / `since`) on leases so backward wall-clock steps can never prune a genuinely new FIFO request.
- Validate `heavy-slot.waiters.json` (including bounded numeric fields and `OverflowError` protection) before any earlier-boot discard or release-side reconciliation, preserving damaged bytes and naming the exact `heavy-slot repair-queue` command with `--dir`.
- Check for pending interrupts after `shutil.which` and immediately before spawn on Windows (exiting `128 + signal` without starting the child) and verify the release result on pre-spawn cancellation.
- Require exact integer `version: 2` (`type(version) is int`) in `heavy-slot.drain` so float `2.0` stays malformed until `resume`.
- Include resolved `--dir` and quoted agent/lease ID arguments in all printed recovery commands, report the actual cap source and invalid-config blockage in `resume`/`status`/`acquire`, harden the privacy test scanner to fail on unreadable tracked files and report only `file:line`, and align README quick-start and exit-code docs with exact CLI behavior.

## 0.2.0 (unreleased)

### Added
- Standalone `heavy-job-slot` package (`src/heavy_job_slot/`, `pyproject.toml`, console script `heavy-slot`, `python -m heavy_job_slot`).
- Unique per-acquisition lease IDs required for `release` so delayed, repeated, or mismatched releases cannot remove a newer lease or erase a damaged seat.
- Safe Drain commands (`heavy-slot drain [--reason]`, `heavy-slot resume`) and `0` support in `heavy-slot.max`, with `draining`, `drain_reason`, `drain_since`, `seats_in_use`, and `drained` reported in `status`.
- Host reboot detection via Linux `/proc/sys/kernel/random/boot_id` and wall-clock-independent Windows boot counter + `GetTickCount64` uptime reset.
- Linux cgroup v2 container memory awareness (`min` of host `/proc/meminfo` and every finite-capped cgroup v2 ancestor up to the cgroup2 mount, failing closed on cgroup probe errors).
- Windows commit charge reporting (`commit_free_gb`, `commit_total_gb`) in `status` (informational; admission gates on physical memory).
- Configurable state dir (`--dir`, `HEAVY_SLOT_DIR`, per-user local app data / XDG state dir), floors, max seats, and TTLs via environment variables and `heavy-slot.json`.
- Monotonic sequence (`seq`) and boot-scoped monotonic TTL tracking in the fair waiter queue.

### Fixed
- Sample memory inside the OS mutex right before admission and compare in exact integer bytes (no rounding before comparison).
- Keep live and unknown process-backed jobs reserved past 90 minutes (90 minutes is now a diagnostic warning for verified process-backed leases instead of a forced takeover).
- Track both wrapper and child process identity in `run` using `Popen`, forward `SIGINT`/`SIGTERM` cleanly, wait for child exit before releasing, and never terminate/kill the child.
- Identify Linux processes with `(boot_id, start_ticks)` instead of NTP-sensitive wall-clock `btime`.
- Fail closed to `1` seat when `heavy-slot.max` is unreadable (never open to `2`).
- Preserve queue position when waiters are refused for low (`76`) or unreadable (`77`) memory, and survive same-second reverse-alphabetical arrivals and forward/backward clock jumps.
- Crash and I/O safety: `fsync` before atomic `os.replace`, temp file cleanup on failure, retry Windows sharing violations on read/replace/unlink, fail closed on invalid UTF-8 / truncated / schema-invalid seat files, and write seat lock before popping waiter.
- Strip and reject empty/whitespace agent and job names; enforce case-insensitive one-seat-per-agent rule.
- Fail explicitly on macOS across all commands (`acquire`, `release`, `status`, `run`, `drain`, `resume`) with a clear "not supported yet" message instead of a silent `77` or touching state.
- Reject malformed `heavy-slot.drain` files (fail closed as draining until `resume`), require a locked mutex snapshot in `status` (reporting `unknown` and exiting non-zero if busy/unreadable), fail closed (`77`) on corrupt `heavy-slot.waiters.json`, return committed leases with a warning if post-commit queue cleanup fails, retry `attach_child` with a warning on persistent failure, parse `run` options anywhere before `--`, install signal handlers before identity lookup and spawn, and reject fractional JSON integers and out-of-range TTLs in config.
