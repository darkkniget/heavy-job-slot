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
from collections.abc import Iterator
from pathlib import Path

ENV_DIR = "HEAVY_SLOT_DIR"
_IO_RETRY_ATTEMPTS = 20
_READ_RETRY_DELAY = 0.02
_WRITE_RETRY_DELAY = 0.05


def default_dir() -> Path:
    """Resolve the default per-user state directory at call time."""
    override = os.environ.get(ENV_DIR, "").strip()
    if override:
        return Path(override)
    if sys.platform == "win32":
        local_app_data = os.environ.get("LOCALAPPDATA", "").strip()
        if local_app_data:
            return Path(local_app_data) / "heavy-job-slot"
        return Path.home() / "AppData" / "Local" / "heavy-job-slot"
    xdg_state = os.environ.get("XDG_STATE_HOME", "").strip()
    if xdg_state:
        return Path(xdg_state) / "heavy-job-slot"
    return Path.home() / ".local" / "state" / "heavy-job-slot"


def resolve_dir(directory: str | Path | None) -> Path:
    return Path(directory) if directory is not None else default_dir()


def quote_cli_arg(value: str) -> str:
    """Quote a CLI argument literally for the current OS shell (no ``$`` expansion)."""
    text = str(value)
    if os.name == "nt":
        escaped = text.replace("'", "''")
        return f"'{escaped}'"
    return shlex.quote(text)


def is_non_default_dir(folder: Path) -> bool:
    """Return True if ``folder`` differs from the current default state directory."""
    try:
        return folder.resolve() != default_dir().resolve()
    except OSError:
        return str(folder) != str(default_dir())


def format_cli_command(subcommand: str, *args: str, folder: Path | None = None) -> str:
    """Format a copy-pasteable ``heavy-slot`` recovery command with explicit ``--dir`` and literal quoting."""
    parts = ["heavy-slot", subcommand]
    target_folder = folder if folder is not None else default_dir()
    try:
        resolved = str(target_folder.resolve())
    except OSError:
        resolved = str(target_folder)
    parts.extend(["--dir", quote_cli_arg(resolved)])
    if args:
        parts.append("--")
        for arg in args:
            parts.append(quote_cli_arg(arg))
    return " ".join(parts)


def _try_lock(fd: int) -> bool:
    os.lseek(fd, 0, os.SEEK_SET)
    if os.name == "nt":
        import msvcrt

        try:
            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            return True
        except OSError:
            return False
    import fcntl

    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return True
    except OSError:
        return False


def _unlock(fd: int) -> None:
    os.lseek(fd, 0, os.SEEK_SET)
    if os.name == "nt":
        import msvcrt

        msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
        return
    import fcntl

    fcntl.flock(fd, fcntl.LOCK_UN)


@contextlib.contextmanager
def file_mutex(path: Path, timeout: float) -> Iterator[None]:
    """Hold an advisory/mandatory OS file lock on ``path`` for the block."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(str(path), os.O_RDWR | os.O_CREAT, 0o600)
    try:
        deadline = time.monotonic() + max(0.0, float(timeout))
        while not _try_lock(fd):
            if time.monotonic() >= deadline:
                raise TimeoutError(f"could not lock {path} within {timeout} seconds")
            time.sleep(0.02)
        try:
            yield
        finally:
            _unlock(fd)
    finally:
        os.close(fd)


def read_bytes_retry(
    path: Path,
    *,
    max_bytes: int | None = None,
    attempts: int = _IO_RETRY_ATTEMPTS,
    delay: float = _READ_RETRY_DELAY,
) -> bytes:
    """Read raw bytes from ``path``, retrying transient Windows sharing violations."""
    last_exc: PermissionError | None = None
    for attempt in range(max(1, attempts)):
        try:
            with open(path, "rb") as handle:
                return handle.read() if max_bytes is None else handle.read(max_bytes)
        except PermissionError as exc:
            last_exc = exc
            if attempt + 1 >= attempts:
                raise
            time.sleep(delay)
    assert last_exc is not None  # pragma: no cover
    raise last_exc


def parse_json_bytes(raw: bytes) -> dict:
    """Decode and parse a UTF-8 JSON object from raw bytes; returns ``{"corrupt": True, ...}`` on error."""
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        return {"corrupt": True, "error": "invalid UTF-8"}
    try:
        value = json.loads(text)
    except ValueError:
        return {"corrupt": True, "error": "truncated or invalid JSON"}
    if not isinstance(value, dict):
        return {"corrupt": True, "error": "JSON root is not an object"}
    return value


def read_json(path: Path) -> dict | None:
    """Read a JSON object from ``path``; None if absent; ``{"corrupt": True, ...}`` on error."""
    try:
        raw = read_bytes_retry(path)
    except FileNotFoundError:
        return None
    except OSError as exc:
        return {"corrupt": True, "error": str(exc)}
    return parse_json_bytes(raw)


def unlink_retry(
    path: Path,
    *,
    attempts: int = _IO_RETRY_ATTEMPTS,
    delay: float = _WRITE_RETRY_DELAY,
) -> None:
    """Remove ``path`` if present, retrying transient Windows sharing violations."""
    for attempt in range(max(1, attempts)):
        try:
            path.unlink()
            return
        except FileNotFoundError:
            return
        except PermissionError:
            if attempt + 1 >= attempts:
                raise
            time.sleep(delay)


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


def write_json_atomic(path: Path, doc: dict) -> None:
    """Durably write ``doc`` as UTF-8 JSON via temp file + fsync + atomic replace."""
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = (json.dumps(doc, indent=2, sort_keys=True) + "\n").encode("utf-8")
    tmp = path.with_name(f"{path.name}.{os.getpid()}.{threading.get_ident()}.{uuid.uuid4().hex[:8]}.tmp")
    try:
        with open(tmp, "wb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        for attempt in range(_IO_RETRY_ATTEMPTS):
            try:
                os.replace(tmp, path)
                _fsync_parent_dir(path.parent)
                return
            except PermissionError:
                if attempt + 1 >= _IO_RETRY_ATTEMPTS:
                    raise
                time.sleep(_WRITE_RETRY_DELAY)
    except BaseException:
        try:
            unlink_retry(tmp, attempts=3, delay=0.01)
        except OSError:
            pass
        raise


def file_mtime(path: Path) -> float | None:
    try:
        return path.stat().st_mtime
    except OSError:
        return None
