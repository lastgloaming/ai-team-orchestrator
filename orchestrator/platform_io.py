"""Cross-platform file locking, atomic replace, and directory durability helpers.

Standard library only.
- On POSIX, uses fcntl.flock for shared and exclusive cross-process locks and fsyncs
  directories after metadata updates.
- On Windows (os.name == "nt"), uses msvcrt.locking for real cross-process byte-range
  locking (never disabled or degraded to a no-op), retries os.replace on transient
  sharing/read-only errors, and skips directory fd fsync while keeping file fsync.
- If neither fcntl nor msvcrt is available at lock time, raises OSError (fail closed).
"""
from __future__ import annotations

import errno
import os
import stat
import time

LOCK_TIMEOUT_SEC = 30.0
LOCK_POLL_SEC = 0.01
REPLACE_RETRIES = 10
REPLACE_SLEEP_SEC = 0.01


def _load_fcntl():
    try:
        import fcntl
    except ImportError:
        return None
    return fcntl


def _load_msvcrt():
    try:
        import msvcrt
    except ImportError:
        return None
    return msvcrt


def lock_backend():
    """Return the active locking backend name: 'msvcrt', 'fcntl', or None."""
    if os.name == "nt":
        return "msvcrt" if _load_msvcrt() is not None else None
    if _load_fcntl() is not None:
        return "fcntl"
    if _load_msvcrt() is not None:
        return "msvcrt"
    return None


def acquire_lock(fd, *, shared=False, timeout=LOCK_TIMEOUT_SEC):
    """Acquire a real cross-process file lock on an open file descriptor."""
    backend = lock_backend()
    if backend == "fcntl":
        fcntl = _load_fcntl()
        fcntl.flock(fd, fcntl.LOCK_SH if shared else fcntl.LOCK_EX)
        return
    if backend == "msvcrt":
        msvcrt = _load_msvcrt()
        deadline = time.monotonic() + timeout
        # Ensure at least 1 byte exists at offset 0 for byte-range locking.
        if os.fstat(fd).st_size == 0:
            os.lseek(fd, 0, os.SEEK_SET)
            os.write(fd, b"\x00")
        while True:
            os.lseek(fd, 0, os.SEEK_SET)
            try:
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                return
            except OSError as exc:
                if exc.errno not in (errno.EACCES, errno.EDEADLK, errno.EAGAIN, 13, 36):
                    raise
                if time.monotonic() >= deadline:
                    raise TimeoutError("timed out acquiring file lock") from exc
                time.sleep(LOCK_POLL_SEC)
    raise OSError("no supported file locking backend available")


def release_lock(fd):
    """Release a file lock acquired by acquire_lock."""
    backend = lock_backend()
    if backend == "fcntl":
        fcntl = _load_fcntl()
        fcntl.flock(fd, fcntl.LOCK_UN)
        return
    if backend == "msvcrt":
        msvcrt = _load_msvcrt()
        os.lseek(fd, 0, os.SEEK_SET)
        msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
        return
    raise OSError("no supported file locking backend available")


def open_lock_file(path, *, readonly=False):
    """Open a lock file suitable for acquire_lock on the current platform."""
    binary = getattr(os, "O_BINARY", 0)
    nofollow = getattr(os, "O_NOFOLLOW", 0)
    if readonly:
        if os.path.islink(path):
            raise OSError("refusing to follow symlink lock file")
        # Windows msvcrt.locking requires read/write access when locking existing files.
        flags = (os.O_RDWR if os.name == "nt" else os.O_RDONLY) | nofollow | binary
        return os.open(path, flags)
    return os.open(path, os.O_RDWR | os.O_CREAT | binary, 0o600)


def open_readonly_nofollow(path):
    """Open an existing regular file read-only without following symlinks."""
    if os.path.islink(path):
        raise OSError("refusing to follow symlink")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    return os.open(path, flags)


def fsync_dir(path):
    """Fsync a directory on POSIX; safely skip on Windows where directory fd fsync is unsupported."""
    if os.name == "nt":
        return
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic_replace(src, dst):
    """Replace dst with src, retrying transient Windows sharing or read-only errors."""
    if os.name != "nt":
        os.replace(src, dst)
        return
    last_exc = None
    for attempt in range(REPLACE_RETRIES):
        try:
            if os.path.exists(dst) and not os.path.isdir(dst):
                mode = os.stat(dst).st_mode
                if not (mode & stat.S_IWRITE):
                    os.chmod(dst, mode | stat.S_IWRITE)
            os.replace(src, dst)
            return
        except PermissionError as exc:
            last_exc = exc
            if attempt + 1 >= REPLACE_RETRIES:
                raise
            time.sleep(REPLACE_SLEEP_SEC)
    if last_exc is not None:
        raise last_exc


def normalize_relpath(path):
    """Normalize a relative path to forward slashes for deterministic manifests."""
    return path.replace("\\", "/")
