"""State directory resolution, OS file mutex, and crash-safe atomic JSON I/O."""

from __future__ import annotations

import contextlib
import json
import os
import shlex
import sys
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import TypeVar

ENV_DIR = "HEAVY_SLOT_DIR"
_IO_RETRY_ATTEMPTS = 20
_READ_RETRY_DELAY = 0.02
_WRITE_RETRY_DELAY = 0.05
_T = TypeVar("_T")


def default_dir() -> Path:
    """Resolve the default per-user state directory at call time."""
    override = os.environ.get(ENV_DIR, "").strip()
    if override:
        return Path(override)
    env_key, parts = (
        ("LOCALAPPDATA", ("AppData", "Local"))
        if sys.platform == "win32"
        else ("XDG_STATE_HOME", (".local", "state"))
    )
    base = os.environ.get(env_key, "").strip()
    return (Path(base) if base else Path.home().joinpath(*parts)) / "heavy-job-slot"


def resolve_dir(directory: str | Path | None) -> Path:
    return Path(directory) if directory is not None else default_dir()


def quote_cli_arg(value: str) -> str:
    """Quote a CLI argument literally for the current OS shell (no ``$`` expansion)."""
    text = str(value)
    return "'" + text.replace("'", "''") + "'" if os.name == "nt" else shlex.quote(text)


def format_cli_command(subcommand: str, *args: str, folder: Path | None = None) -> str:
    """Format a copy-pasteable ``heavy-slot`` recovery command with explicit ``--dir``."""
    target = folder if folder is not None else default_dir()
    try:
        resolved = str(target.resolve())
    except OSError:
        resolved = str(target)
    tail = ["--", *(quote_cli_arg(arg) for arg in args)] if args else []
    return " ".join(["heavy-slot", subcommand, "--dir", quote_cli_arg(resolved), *tail])


def _flock(fd: int, lock: bool) -> bool:
    """Acquire (non-blocking) or release the OS file lock on ``fd``."""
    os.lseek(fd, 0, os.SEEK_SET)
    if os.name == "nt":
        import msvcrt

        try:
            msvcrt.locking(fd, msvcrt.LK_NBLCK if lock else msvcrt.LK_UNLCK, 1)
            return True
        except OSError:
            if not lock:
                raise
            return False
    import fcntl

    try:
        fcntl.flock(fd, (fcntl.LOCK_EX | fcntl.LOCK_NB) if lock else fcntl.LOCK_UN)
        return True
    except OSError:
        if not lock:
            raise
        return False


@contextlib.contextmanager
def file_mutex(path: Path, timeout: float) -> Iterator[None]:
    """Hold an advisory/mandatory OS file lock on ``path`` for the block."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(str(path), os.O_RDWR | os.O_CREAT, 0o600)
    try:
        deadline = time.monotonic() + max(0.0, float(timeout))
        while not _flock(fd, lock=True):
            if time.monotonic() >= deadline:
                raise TimeoutError(f"could not lock {path} within {timeout} seconds")
            time.sleep(0.02)
        try:
            yield
        finally:
            _flock(fd, lock=False)
    finally:
        os.close(fd)


def _retry_permission(action: Callable[[], _T], attempts: int, delay: float) -> _T:
    """Retry transient Windows sharing-violation ``PermissionError`` failures."""
    total = max(1, attempts)
    for attempt in range(total):
        try:
            return action()
        except PermissionError:
            if attempt + 1 >= total:
                raise
            time.sleep(delay)
    raise AssertionError("unreachable")  # pragma: no cover


def read_bytes_retry(
    path: Path, *, max_bytes: int | None = None,
    attempts: int = _IO_RETRY_ATTEMPTS, delay: float = _READ_RETRY_DELAY,
) -> bytes:
    """Read raw bytes from ``path``, retrying transient Windows sharing violations."""
    def _read() -> bytes:
        with open(path, "rb") as handle:
            return handle.read() if max_bytes is None else handle.read(max_bytes)
    return _retry_permission(_read, attempts, delay)


def parse_json_bytes(raw: bytes) -> dict:
    """Decode and parse a UTF-8 JSON object; return ``{"corrupt": True, ...}`` on error."""
    try:
        value = json.loads(raw.decode("utf-8"))
    except UnicodeDecodeError:
        return {"corrupt": True, "error": "invalid UTF-8"}
    except ValueError:
        return {"corrupt": True, "error": "truncated or invalid JSON"}
    if not isinstance(value, dict):
        return {"corrupt": True, "error": "JSON root is not an object"}
    return value


def read_json(path: Path) -> dict | None:
    """Read a JSON object from ``path``; None if absent; ``{"corrupt": True, ...}`` on error."""
    try:
        return parse_json_bytes(read_bytes_retry(path))
    except FileNotFoundError:
        return None
    except OSError as exc:
        return {"corrupt": True, "error": str(exc)}


def unlink_retry(
    path: Path, *, attempts: int = _IO_RETRY_ATTEMPTS, delay: float = _WRITE_RETRY_DELAY
) -> None:
    """Remove ``path`` if present, retrying transient Windows sharing violations."""
    try:
        _retry_permission(path.unlink, attempts, delay)
    except FileNotFoundError:
        return


def _fsync_parent_dir(directory: Path) -> None:
    """Best-effort fsync of the parent directory on POSIX."""
    if os.name == "nt":
        return
    try:
        dir_fd = os.open(str(directory), os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(dir_fd)
    except OSError:
        pass
    finally:
        os.close(dir_fd)


def write_bytes_atomic(
    path: Path,
    payload: bytes,
    *,
    sync_dir: Callable[[Path], None] | None = None,
    replace_attempts: int = _IO_RETRY_ATTEMPTS,
    include_thread: bool = True,
) -> None:
    """Durably write raw bytes via temp file + fsync + atomic replace + parent dir fsync."""
    path.parent.mkdir(parents=True, exist_ok=True)
    parts = [path.name, str(os.getpid())]
    if include_thread:
        parts.append(str(threading.get_ident()))
    parts.extend([uuid.uuid4().hex[:8], "tmp"])
    tmp = path.with_name(".".join(parts))

    def _replace_and_sync() -> None:
        os.replace(tmp, path)
        (_fsync_parent_dir if sync_dir is None else sync_dir)(path.parent)

    try:
        with open(tmp, "wb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        _retry_permission(_replace_and_sync, replace_attempts, _WRITE_RETRY_DELAY)
    except BaseException:
        try:
            unlink_retry(tmp, attempts=3, delay=0.01)
        except OSError:
            pass
        raise


def write_json_atomic(path: Path, doc: dict) -> None:
    """Durably write ``doc`` as UTF-8 JSON via temp file + fsync + atomic replace."""
    payload = (json.dumps(doc, indent=2, sort_keys=True) + "\n").encode("utf-8")
    write_bytes_atomic(path, payload)
