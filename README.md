# heavy-job-slot

A zero-dependency, stdlib-only Python CLI and library that coordinates memory-heavy jobs across multiple local agents or automation runners sharing a single workstation or build host.

## Why

When several local coding agents, CI runners, or background scripts share one host, starting multiple browser test suites, container builds, or full test runs at once causes out-of-memory kills. Conversely, limiting a 64 GiB workstation to strictly one job wastes idle capacity when plenty of RAM is free.

`heavy-job-slot` provides a single-host admission gate:

- **Memory-aware concurrency:** Up to 2 heavy jobs at once by default, gated on exact available RAM bytes sampled inside an OS file mutex right before admission.
- **Fair turns:** A persisted monotonic-sequence FIFO queue prevents starvation even under memory pressure, same-second arrivals, or wall-clock jumps, fails closed on corrupt queue state, and provides `heavy-slot repair-queue` for safe backup-and-reset recovery.
- **Read-only liveness & reboot safety:** Never kills processes and never sends signals to probe liveness. Live or unknown process-backed jobs keep their seat (never taken over by a timeout); only positively exited processes or a wall-clock-independent host reboot free a seat. An orphaned launch reservation whose child cannot be proven gone stays held until host reboot or manual lease-based release (with warnings and the exact recovery command).
- **Safe drain:** Pause new admissions atomically while active jobs finish cleanly, without killing jobs or recommending a host restart.

## Use cases

- **Several AI coding agents on one PC.** Each agent runs its own heavy tests or builds. By default, at most 2 heavy jobs run at once, and the second one starts only when enough memory is free.
- **Local CI runners or scheduled scripts.** Nightly test suites, backups, or exports that must not overlap and crash the machine (set the cap to `1` for strictly non-overlapping work).
- **Container builds and image pulls.** Build or compose jobs that each need many GB of RAM.
- **Local AI models.** Model runs that load large weights into memory alongside other heavy work.
- **Maintenance windows.** `drain` stops new heavy jobs, lets the running ones finish, then `resume` opens the gate again. Nothing is killed.

It is NOT a cluster scheduler or a job queue service. It coordinates jobs on one host only.

## How to use (summary)

1. Install it (see Install below). Every cooperating agent or script on the host must point to the same state directory. **0.x supports one OS user account per state folder**: use the per-user default folder, or pass a custom local folder owned by that same user via `--dir` / `HEAVY_SLOT_DIR`.
2. Prefix your heavy command with `heavy-slot run <agent-name> <job-name> --`, for example:
   ```bash
   heavy-slot run agent-a demo-job -- python -c "import time; time.sleep(2)"
   ```
   `heavy-slot run` checks the gate **once**: if a seat and enough memory are available, it runs your command and releases the seat automatically when the command exits. If the slot is full, draining, another agent's turn, or memory is low, it launches nothing and exits immediately (`75` or `76`); retry later (for example every 2 to 10 minutes).
3. The default cap allows **2** heavy jobs at once (from 2 different agents). For "never overlap" work, set the cap to `1` by writing `1` into `<state_dir>/heavy-slot.max`, setting `HEAVY_SLOT_MAX_SEATS=1`, or setting `"max_seats": 1` in `<state_dir>/heavy-slot.json`.
4. Check what is running with `heavy-slot status` (or `heavy-slot status --json` for machine-readable output).
5. Before maintenance: run `heavy-slot drain`, wait until `heavy-slot status --json` reports `"drained": true` (plain `heavy-slot status` prints `DRAINED`), do the work, then run `heavy-slot resume`. While drained, `heavy-slot run` exits `75` immediately and launches nothing.

## Install

Requires Python 3.10 or newer. No third-party runtime dependencies.

Install from a local source checkout:

```bash
pip install .
```

After the first release on the package index (PyPI):

```bash
pip install heavy-job-slot
```

## Quick Start

All cooperating agents on the host must point to the same state directory. **0.x supports one OS user account per state folder:**

- Use the per-user default folder automatically, or pass a custom local folder owned by that same account via `--dir <path>` or `HEAVY_SLOT_DIR`.
- Sharing one state directory across separate OS user accounts is not supported in 0.x.

### Recommended: `run` (automatic seat lifecycle)

`heavy-slot run` checks admission once, acquires a seat if available, launches your foreground command via `Popen`, records both wrapper and child process identity, handles signals cleanly, waits until the child exits, and releases the seat automatically by its unique lease ID. It does **not** wait in a loop if refused; on exit `75` or `76`, nothing is launched and your caller/agent retries later.

Wrapper options such as `--dir` and `--isolate-session` may appear anywhere before `--`; everything after `--` is passed verbatim to your command:

```bash
# Runnable smoke example:
heavy-slot run agent-a demo-job -- python -c "import time; time.sleep(2)"

# With your command and an explicit state directory:
heavy-slot run agent-a build --dir /path/to/state -- <your-command> [args...]
```

By default, up to **2** different agents may run concurrently if at least 20 GiB of memory is free for the second seat:

```bash
heavy-slot run agent-b job-two -- <your-second-command> [args...]
```

For strictly non-overlapping work (at most 1 job at a time), set the cap to `1`:

```bash
# Runtime file override (takes effect immediately, no restart needed):
echo 1 > /path/to/state/heavy-slot.max

# Or via environment variable:
HEAVY_SLOT_MAX_SEATS=1 heavy-slot run agent-a build -- <your-command>
```

Do not manually release a seat while `heavy-slot run` is running; manual `heavy-slot release` is only for recovery if the wrapper itself ended abnormally **after** confirming the child job is no longer running. Printed recovery commands always include the resolved effective `--dir`, use literal shell quoting (no `$` expansion), and place `--` before `release` positional arguments.

### Manual lease (`acquire` / `release`)

If you cannot wrap the command with `run`, acquire a seat with `--pid` (recommended so liveness is process-backed) and pass the returned lease ID to `release`:

```bash
heavy-slot acquire agent-a build --pid 12345
# Prints: Lease ID: <lease-id>

heavy-slot release agent-a --lease-id <lease-id>
# Or positional:
heavy-slot release agent-a <lease-id>
```

A delayed, repeated, or mismatched lease ID will never delete a newer lease or erase a damaged seat file.

### Inspecting state (`status`)

```bash
heavy-slot status
heavy-slot status --json
```

`status` reads seats, queue, cap, and drain state together in one mutex-protected snapshot (sampling host boot identity and monotonic clocks inside the mutex). If it cannot acquire the mutex, it reports `state: "unknown"`, `drained: null`, and exits non-zero (`75` on timeout, `77` on OS error) rather than risking a false "free" or "drained" result. When a damaged queue, invalid configuration, unreadable seat, or unreadable/unsupported memory probe blocks admissions, plain `status` leads with `BLOCKED` (showing active seat occupancy too, even when one seat is currently held), sets `admissions_blocked: true`, and lists the exact `heavy-slot repair-queue` command (for queue damage), the exact config file or environment variable to fix (for configuration errors), or the memory/cgroup diagnostic in `Warnings:`.

### Recovering a damaged waiter queue (`repair-queue`)

If `heavy-slot.waiters.json` becomes unreadable or schema-invalid, admissions fail closed (`77`) and the damaged bytes are preserved untouched. Run the exact command printed in the refusal/warning (which always includes `--dir`):

```bash
heavy-slot repair-queue
heavy-slot repair-queue --dir /path/to/state
```

`repair-queue` locks the mutex, reads the queue file bytes once, and validates those exact bytes before taking any action. An I/O error returns `77` and changes nothing; an already-valid queue is left untouched. If the bytes are invalid, `repair-queue` durably backs them up right next to the queue file with a UTC timestamp (`heavy-slot.waiters.json.corrupt-<timestamp>.bak`), syncs the parent directory where supported, and then removes the damaged live file (resetting to an empty queue and clearing prior FIFO wait order).

## The Two-Seat Policy & Refusal Order

- **At most 2 seats (default):** Two *different* agents may hold one seat each. Agent names are stripped and compared case-insensitively (`agent-a` and `AGENT-A` are the same agent and can never hold both seats). Set cap to `1` via `heavy-slot.max`, `HEAVY_SLOT_MAX_SEATS=1`, or `heavy-slot.json` for strictly single-job execution.
- **Exact-byte memory floors (defaults):**
  - First seat: **8 GiB** (`8 * 1024^3` bytes) free.
  - Second seat: **20 GiB** (`20 * 1024^3` bytes) free.
  - Memory is sampled *inside* the OS mutex immediately before admission and compared in exact integer bytes (values are rounded only for display).
- **Fair FIFO queue:**
  - Agents refused because seats are full, another agent is ahead, second-seat memory is below 20 GiB, or memory is temporarily low/unreadable (`76`/`77`) keep their place in line as long as they poll within the waiter TTL (default 15 minutes).
  - Queue order uses a persisted monotonic sequence counter (`seq`), per-entry `waiter_id`, and boot-scoped monotonic TTL tracking, so same-second arrivals and wall-clock jumps cannot reorder, silently expire, or mistakenly prune active waiters.
  - An unreadable or malformed `heavy-slot.waiters.json` is validated before any reboot discard or release reconciliation, fails closed (`77`), and is preserved on disk until `heavy-slot repair-queue` backs it up and resets it.
- **No takeover of live jobs:**
  - Process-backed leases (created by `run` or `acquire --pid`) remain held as long as any tracked process (wrapper or child) is alive or unknown, even past 90 minutes. Crossing 90 minutes emits a diagnostic warning in `status` instead of taking over the seat.
  - A seat becomes stale only on positive evidence: every tracked process has exited (or its PID was reused), or the host has rebooted (wall-clock-independent `boot_id` change or monotonic uptime reset).
  - If a wrapper exits before recording `child_pid` (`launching: true`), the unrecorded child cannot be proven gone: the seat **never frees on a timeout alone** and stays held until a positive host reboot or manual `heavy-slot release` after confirming the job is no longer running. Crossing `launch_timeout_minutes` (default 5 minutes, measured with one shared in-lock monotonic deadline across `acquire`, `drain`, and `status`) escalates the warning in `status` and blocked `acquire` output with the exact lease-based release command.
  - Timer-only leases (manual `acquire` without `--pid`) expire after the lock TTL (default 90 minutes) or on host reboot.

### Admission & Drain Refusal Priority

Inside the mutex, `acquire` (and `run` before launching) evaluates refusals in this exact order:

1. **Invalid or unreadable configuration** (`heavy-slot.json` or environment variable) -> `77`.
2. **Active drain** (`heavy-slot.drain` present — valid or malformed — or effective cap `0` from `heavy-slot.max` / config) -> `75` immediately without launching anything (refreshes an existing waiter if the queue file is valid; if refreshing the waiter file fails with an OS I/O error, returns `77`).
3. **Corrupt or schema-invalid seat file** (`heavy-slot.lock` / `heavy-slot.seat2.lock`) -> `77`.
4. **Unreadable or malformed waiter queue** (`heavy-slot.waiters.json`) -> `77` (preserves the file and prints the exact `heavy-slot repair-queue` recovery command).
5. **Caller already holds a seat** (case-insensitive agent match) -> `75`.
6. **Memory unreadable** -> `77` (records/refreshes waiter).
7. **Available memory below first-seat floor** (default `8 GiB`) -> `76` (records/refreshes waiter).
8. **All allowed seats are held** -> `75` (records/refreshes waiter).
9. **Another eligible agent is ahead in the FIFO queue** -> `75` (records/refreshes waiter).
10. **One seat is held and available memory is below second-seat floor** (default `20 GiB`) -> `75` (records/refreshes waiter).

## Safe Drain & Runtime Cap

Pause new admissions atomically without interrupting running jobs:

```bash
heavy-slot drain --reason "host maintenance"
heavy-slot status --json
# draining: true, seats_in_use: 2, drained: false -> once jobs finish: drained: true
heavy-slot resume
```

While drained, `heavy-slot run` and `heavy-slot acquire` exit `75` immediately and start nothing.

Any existing `heavy-slot.drain` file that is not in the exact valid schema (for example `{"draining": 0}`, `{"version": 2.0, ...}`, `null`, `""`, `[]`, or invalid JSON) fails **closed** as draining (`drained: false` with a warning) until `heavy-slot resume` removes it.

You can also control the live concurrency limit with `heavy-slot.max` inside the state directory (read on every call, no restart needed):

- **Precedence:** An existing `heavy-slot.max` file **takes precedence over** the configured maximum (`HEAVY_SLOT_MAX_SEATS` / `heavy-slot.json` `max_seats`). Removing `heavy-slot.max` restores the configured maximum — which may itself be `0`, `1`, or `2` (the built-in default is `2`).
- `2`: allow up to 2 seats.
- `1`: allow at most 1 seat at a time (use this for "never overlap" jobs).
- `0`: drain mode (0 new admissions).
- Any other content or an unreadable existing `heavy-slot.max` fails **closed** to `1` seat (never open to `2`).

`heavy-job-slot` never kills jobs, never restarts the host, and never recommends a host restart.

## Configuration

State directory precedence:

1. `--dir <path>`
2. `HEAVY_SLOT_DIR` environment variable
3. Per-user default (per OS account):
   - Windows: `%LOCALAPPDATA%\heavy-job-slot`
   - Linux: `$XDG_STATE_HOME/heavy-job-slot` (or `~/.local/state/heavy-job-slot`)

Threshold and TTL precedence: explicit `SlotConfig` (Python API) > environment variables > `<state_dir>/heavy-slot.json` > built-in defaults.

| Setting | Environment Variable | `heavy-slot.json` Key | Default |
|---|---|---|---|
| First seat floor | `HEAVY_SLOT_MIN_FREE_GIB` | `first_seat_min_free_gib` | `8` (GiB) |
| Second seat floor | `HEAVY_SLOT_SECOND_SEAT_MIN_FREE_GIB` | `second_seat_min_free_gib` | `20` (GiB) |
| Max seats | `HEAVY_SLOT_MAX_SEATS` | `max_seats` | `2` (`0`, `1`, or `2`) |
| Diagnostic / timer-only TTL | `HEAVY_SLOT_LOCK_TTL_MINUTES` | `lock_ttl_minutes` | `90` (minutes) |
| Waiter TTL | `HEAVY_SLOT_WAITER_TTL_MINUTES` | `waiter_ttl_minutes` | `15` (minutes) |
| Orphaned launch warning threshold | `HEAVY_SLOT_LAUNCH_TIMEOUT_MINUTES` | `launch_timeout_minutes` | `5` (minutes) |

Invalid configuration (unreadable `heavy-slot.json`, fractional integers, out-of-range TTLs, or invalid environment variables) blocks `acquire` and `run` with exit `77`. Under invalid configuration, `status` sets `admissions_blocked: true`, leads with `BLOCKED` even when a seat is held, names the exact config file path or environment variable to fix in `Warnings:`, and still returns `0` when it acquires the mutex; `resume` removes `heavy-slot.drain` while reporting that admissions remain blocked until configuration is fixed.

## Signal Handling & Ctrl+C Behavior (`run`)

`heavy-slot run` installs its signal handlers **before** wrapper identity lookup, admission, executable lookup, and child launch so startup interrupts do not leave an untracked seat or start a child after cancellation.

- **Before the child exists** (before `acquire`, or between `acquire` and `Popen`): receiving `SIGINT` or `SIGTERM` cancels startup immediately, releases the seat if one was already acquired (or prints the exact recovery command if release fails), does **not** launch the wrapped command, and exits `128 + signal` (e.g., `130` for `SIGINT`, `143` for `SIGTERM`).

Delivery once spawning starts differs by OS:

- **POSIX (Linux):** By default, `run` keeps the wrapped command in the **caller's terminal session and foreground process group** (no `start_new_session=True`), so `/dev/tty` works normally and terminal Ctrl+C (`SIGINT`) is delivered directly by the terminal to the wrapped command and its foreground workers. Both startup-queued signals and steady-state signals use one shared delivery rule based on actual controlling-terminal foreground-group membership (`/dev/tty` and `tcgetpgrp`, not `isatty()`, so redirecting stdin/stdout/stderr does not cause duplicate Ctrl+C delivery): in default mode, the wrapper suppresses duplicate `SIGINT` forwarding when in the controlling terminal's foreground process group, and forwards `SIGTERM` (and `SIGINT` when outside a foreground terminal group) to the direct child once. Pass `--isolate-session` to opt into `start_new_session=True` (detaches `/dev/tty` and forwards both `SIGINT` and `SIGTERM` once to the direct child). In all modes, `run` waits until the direct child exits and then releases the seat; if the child exits due to signal `N`, `run` exits `128 + N`.
- **Windows:** `run` installs handlers for `SIGINT` and `SIGBREAK` and checks for pending interrupts after `shutil.which` and immediately before spawn. Once launch begins, the Windows console delivers Ctrl+C / Ctrl+Break directly to the child in the shared console process group while the wrapper stays alive, finishes waiting for the child, and releases the seat. Windows does not support POSIX-style targeted `SIGTERM` delivery to an arbitrary process; interrupt the job via console Ctrl+C / Ctrl+Break or stop it gracefully from within the child.

## Exit Codes

### Summary by Constant

| Code | Constant | Meaning |
|---|---|---|
| `0` | `EXIT_OK` | Success (or wrapped command exited `0`). |
| `1` | `EXIT_NOT_HOLDER` | Release refused: wrong agent, wrong/stale lease ID, or unmatched damaged seat. Nothing changed. |
| `2` | `EXIT_USAGE` | Invalid arguments, unsupported platform (macOS), or wrapped command could not be started. |
| `75` | `EXIT_WAIT_BUSY` | Wait and retry: draining, seats full, below second-seat floor, another agent's turn, already holding a seat, or mutex busy. |
| `76` | `EXIT_WAIT_MEMORY` | Wait and retry: available memory is below the first-seat floor (default `8 GiB`). |
| `77` | `EXIT_CANNOT_CHECK` | Fail-closed error: unreadable memory, invalid config, corrupt seat/waiter state, failed drain waiter refresh, or mutex OS error. |

### Exit Codes per Command

| Command | Possible Exit Codes | Notes |
|---|---|---|
| `acquire` | `0`, `2`, `75`, `76`, `77` | `0` prints the lease ID (and warns on stderr if post-commit queue cleanup or mutex exit failed; never hides a committed seat). `77` also covers a failed waiter refresh I/O error under drain. |
| `release` | `0`, `1`, `2`, `75`, `77` | `0` when the matching lease is released or when the state directory is already free (idempotent repeated release). `1` when another agent/lease holds the slot or a damaged seat has no matching lease. `77` on mutex/state OS error or if reconciling a lease's consumed waiter encounters a malformed `heavy-slot.waiters.json` (seat is still freed and damaged queue is preserved). |
| `status` | `0`, `2`, `75`, `77` | `0` for a coherent locked snapshot, even when `warnings` reports unreadable memory, invalid config, or corrupt state. `75` (mutex timeout) or `77` (mutex OS error) when locked state cannot be read (`state: "unknown"`, `drained: null`). |
| `run` | `2`, `75`, `76`, `77`, `128 + signal`, or child exit code | Returns `2`/`75`/`76`/`77` if validation, platform check, admission, drain waiter refresh I/O, or spawn fails. Returns `128 + signal` if interrupted before the child starts. Once the child starts, returns the child's exit code (normalized to `128 + N` on POSIX signal exit; may overlap with `75`/`76`/`77` if the child itself exits with those codes). |
| `drain` | `0`, `2`, `75`, `77` | `0` once the drain marker is written atomically and active seats are counted under the mutex. |
| `resume` | `0`, `2`, `75`, `77` | `0` once `heavy-slot.drain` is removed. Accurately notes if admissions remain paused because the effective cap is `0` (naming `heavy-slot.max` vs. configured cap) or remain blocked because configuration is invalid. |
| `repair-queue` | `0`, `2`, `75`, `77` | `0` once a damaged `heavy-slot.waiters.json` is backed up next to it with a timestamp and reset to an empty queue (or confirmed already valid/empty). |

## Platform Support

| Platform | Status | Memory Source | Process & Boot Identity |
|---|---|---|---|
| Windows | Supported | `GlobalMemoryStatusEx` (`ullAvailPhys` / `ullTotalPhys`). Commit charge (`ullAvailPageFile` / `ullTotalPageFile`) is exposed in `status` as informational only (not gated on). | `OpenProcess` + `WaitForSingleObject` + `GetProcessTimes` (read-only); wall-clock-independent boot detection via Windows `BootId` counter and `GetTickCount64` uptime reset sampled inside the mutex (matching `BootId` is positive same-boot evidence; clock steps never evict live jobs or drop waiters). |
| Linux | Supported | `/proc/meminfo` (`MemAvailable` / `MemTotal`), capped by cgroup v2: maps `/proc/self/cgroup` through the matching `cgroup2` mount's mount-root (field 4 of `/proc/self/mountinfo`), walks mapped ancestors up to the mount point, and takes the minimum **conservative raw headroom** `max(0, memory.max - memory.current)` (without adding reclaimable cache from `memory.stat`). Cgroup v1 memory controllers and unmapped/missing cgroup2 mounts refuse admission with a clear diagnostic and set `admissions_blocked: true` in `status` rather than silently using host RAM; hosts without a memory controller continue using host RAM. | `/proc/<pid>/stat` raw `starttime` ticks + `/proc/sys/kernel/random/boot_id` (immune to wall-clock/NTP jumps). |
| macOS | Planned | Not implemented yet; all commands (`acquire`, `release`, `status`, `run`, `drain`, `resume`, `repair-queue`) fail fast with exit `2` and a clear unsupported-platform message without touching state. | Planned. |

## Known Limits

- **Linux cgroup v1 and unverified cgroup v2 mounts refused in 0.x:** Processes under a Linux cgroup v1 memory controller, or under cgroup v2 when `/proc/self/mountinfo` is absent, masked, or has no matching `cgroup2` mount, are refused with exit `77` and an explicit diagnostic rather than silently falling back to host RAM. Run under cgroup v2 with a verified matching `cgroup2` mount exposed in the gate's namespace.
- **One OS user account per state folder in 0.x:** State files and the mutex (`0600` on POSIX) are scoped to a single OS user account. Sharing one state directory across separate OS accounts is not supported in 0.x.
- **Ambiguous orphaned launches stay held until manual release or reboot:** If a `heavy-slot run` wrapper exits after spawning a child (or its wrapper identity stays unverifiable) before recording `child_pid`, the child cannot be proven gone. The seat never frees on a timeout alone; after confirming yourself that both the wrapper and the job are stopped, run the exact `heavy-slot release` command printed past the launch warning threshold in `status` or blocked `acquire` (including same-agent refusal) output, or reboot the host.
- **Queue compaction with legacy leases:** If the waiter queue compacts at `MAX_SEQ` while a legacy lease without a `waiter_id` is still held and the host wall clock later returns to that lease's timestamp, a fresh waiter reusing that sequence number can be pruned early; retry `acquire` or `run` to rejoin the queue.
- **Narrow pre-fork Ctrl+C window on POSIX:** On Linux in default foreground TTY mode, a Ctrl+C (`SIGINT`) arriving after the final pre-spawn check and before the child process is created can be dropped instead of cancelling the new child; press Ctrl+C again once the child is running (or pass `--isolate-session`).
- **Windows PowerShell 5.1 quoting:** On Windows PowerShell 5.1, an agent name containing a double quote (`"`) breaks native argument passing in printed `heavy-slot release` commands; use PowerShell 7, retype the command with escaped quotes, or avoid double quotes in agent names.
- **Queue repair read timeouts and sync errors:** During `heavy-slot repair-queue`, a file read timeout on `heavy-slot.waiters.json` is reported as mutex busy (exit `75` instead of `77`) and a parent-directory sync `EIO` does not abort before removing the damaged file; check disk health and verify the `.corrupt-*.bak` backup is readable before discarding it.
- **Drain headline precedence in `status`:** When `heavy-slot.drain` is active alongside a damaged queue, invalid configuration, or memory-probe failure, plain `heavy-slot status` leads with `DRAINING` or `DRAINED` instead of `BLOCKED`; read the `Warnings:` section (or check `admissions_blocked` in `heavy-slot status --json`) before running `resume`.
- **Extreme-length numeric config values:** Setting a threshold environment variable such as `HEAVY_SLOT_MIN_FREE_GIB` to a value exceeding Python's integer-string digit limit (4,300+ digits) still blocks admissions (`77`), but the warning may not name which variable failed; inspect and shorten or unset your `HEAVY_SLOT_*` environment variables.
- **Point-in-time admission gate:** Memory is checked right before a job starts. If admitted jobs allocate much more RAM later, `heavy-job-slot` lets them continue and never kills them; size the 8 GiB / 20 GiB floors accordingly.
- **Foreground commands:** `heavy-slot run` tracks the wrapper and its direct child PID. Commands should stay in the foreground for the job's lifetime rather than daemonizing and exiting immediately; if a wrapped command spawns detached background workers that outlive the direct child, the seat is released when the direct child exits.
- **Single-host local filesystem:** State files and OS file locks (`msvcrt.locking` / `fcntl.flock`) require a shared local filesystem on one host within one PID and memory namespace. Do not share a state directory over NFS/SMB across hosts.
- **Windows commit charge:** Exposed in `status` (`commit_free_gb`, `commit_total_gb`) for operator visibility, but admission currently gates on physical available memory only.
- **macOS not yet implemented:** Commands fail fast with exit `2` on macOS until macOS probes are implemented.
- **Fail-closed corruption recovery:** Invalid UTF-8, truncated JSON, numeric overflow, or schema-invalid seat/waiter files fail closed (`77`) and cannot be erased by an unmatched `release`. For a damaged waiter queue, run the printed `heavy-slot repair-queue` command. For a damaged seat file, independently confirm the job is no longer running before inspecting or removing the affected seat file.

## Development & Tests

```bash
python -m pytest -q tests -p no:cacheprovider
```

## How it was built

Ray Ting ([darkkniget](https://github.com/darkkniget)) designed and directed this tool for his own workstation, where
several AI coding agents share one PC and kept crashing each other's test runs. AI coding agents (Claude Code, OpenAI
Codex and Google Gemini) wrote and refactored the code under his direction. Every change went through independent AI
review rounds and the full test suite on Windows and Linux. It is an early 0.x release: read "Known Limits" before you
rely on it.
