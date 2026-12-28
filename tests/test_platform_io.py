"""Platform IO and cross-platform compatibility regression tests.

Note: On Linux these tests exercise the POSIX fcntl path directly and verify the
Windows (os.name == 'nt' / msvcrt) dispatch contract with a fake msvcrt module.
They do not substitute for running scripts/verify_windows_py312.ps1 on a real
Windows Python 3.12 host.
"""
import errno
import os
import stat
import subprocess
import sys
import tempfile
import types
import unittest
from unittest import mock

from orchestrator import platform_io


class _FakeMsvcrt(types.SimpleNamespace):
    LK_NBLCK = 2
    LK_UNLCK = 0

    def __init__(self, fail_times=0):
        super().__init__()
        self.fail_times = fail_times
        self.calls = []

    def locking(self, fd, mode, nbytes):
        self.calls.append((fd, mode, nbytes))
        if mode == self.LK_NBLCK and self.fail_times > 0:
            self.fail_times -= 1
            raise OSError(errno.EACCES, "lock held")


class PlatformIoTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = self.tmp.name

    def tearDown(self):
        self.tmp.cleanup()

    def test_import_succeeds_without_fcntl(self):
        code = (
            "import sys; sys.modules['fcntl'] = None; "
            "import orchestrator.adapters, orchestrator.delivery, "
            "orchestrator.control_panel, orchestrator.upgrade_rollback, "
            "orchestrator.control_ingest, orchestrator.intake_view, "
            "orchestrator.halt, orchestrator.v1, orchestrator.integration_adapter; "
            "print('IMPORT_OK')"
        )
        proc = subprocess.run(
            [sys.executable, "-B", "-W", "error", "-c", code],
            capture_output=True, text=True, check=False,
        )
        self.assertEqual(proc.returncode, 0, msg=proc.stderr)
        self.assertEqual(proc.stdout.strip(), "IMPORT_OK")

    def test_windows_msvcrt_lock_dispatch_retries_and_unlocks(self):
        fake = _FakeMsvcrt(fail_times=2)
        lock_path = os.path.join(self.root, ".lock")
        fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            with mock.patch.object(platform_io.os, "name", "nt"),                  mock.patch.object(platform_io, "_load_msvcrt", return_value=fake),                  mock.patch.object(platform_io.time, "sleep"):
                self.assertEqual(platform_io.lock_backend(), "msvcrt")
                platform_io.acquire_lock(fd, shared=False, timeout=1.0)
                self.assertEqual(os.fstat(fd).st_size, 1)
                self.assertEqual(len(fake.calls), 3)
                self.assertTrue(all(mode == fake.LK_NBLCK and n == 1 for _, mode, n in fake.calls))
                platform_io.release_lock(fd)
                self.assertEqual(fake.calls[-1], (fd, fake.LK_UNLCK, 1))
        finally:
            os.close(fd)

    def test_windows_msvcrt_lock_timeout_raises(self):
        fake = _FakeMsvcrt(fail_times=100)
        lock_path = os.path.join(self.root, ".lock")
        fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            with mock.patch.object(platform_io.os, "name", "nt"),                  mock.patch.object(platform_io, "_load_msvcrt", return_value=fake),                  mock.patch.object(platform_io.time, "sleep"):
                with self.assertRaises(TimeoutError):
                    platform_io.acquire_lock(fd, shared=False, timeout=0.0)
        finally:
            os.close(fd)

    def test_fail_closed_when_no_lock_backend_available(self):
        lock_path = os.path.join(self.root, ".lock")
        fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            with mock.patch.object(platform_io, "_load_fcntl", return_value=None),                  mock.patch.object(platform_io, "_load_msvcrt", return_value=None):
                self.assertIsNone(platform_io.lock_backend())
                with self.assertRaises(OSError):
                    platform_io.acquire_lock(fd)
                with self.assertRaises(OSError):
                    platform_io.release_lock(fd)
        finally:
            os.close(fd)

    def test_fsync_dir_skips_on_windows_and_syncs_on_posix(self):
        with mock.patch.object(platform_io.os, "name", "nt"),              mock.patch.object(platform_io.os, "open") as m_open:
            platform_io.fsync_dir(self.root)
            m_open.assert_not_called()

        if os.name != "nt":
            calls = []
            real_fsync = os.fsync
            def spy(fd):
                calls.append(fd)
                return real_fsync(fd)
            with mock.patch.object(platform_io.os, "fsync", side_effect=spy):
                platform_io.fsync_dir(self.root)
            self.assertEqual(len(calls), 1)

    def test_atomic_replace_retries_on_windows_permission_error(self):
        src = os.path.join(self.root, "src.tmp")
        dst = os.path.join(self.root, "dst.json")
        with open(src, "wb") as f:
            f.write(b"new")
        with open(dst, "wb") as f:
            f.write(b"old")
        os.chmod(dst, stat.S_IREAD)
        attempts = {"n": 0}
        real_replace = os.replace

        def flaky_replace(a, b):
            attempts["n"] += 1
            if attempts["n"] < 3:
                raise PermissionError("transient sharing violation")
            return real_replace(a, b)

        with mock.patch.object(platform_io.os, "name", "nt"),              mock.patch.object(platform_io.os, "replace", side_effect=flaky_replace),              mock.patch.object(platform_io.time, "sleep"):
            platform_io.atomic_replace(src, dst)

        self.assertEqual(attempts["n"], 3)
        with open(dst, "rb") as f:
            self.assertEqual(f.read(), b"new")

    def test_normalize_relpath(self):
        self.assertEqual(platform_io.normalize_relpath(r"sub\dir\file.json"), "sub/dir/file.json")
        self.assertEqual(platform_io.normalize_relpath("a/b/c.txt"), "a/b/c.txt")


if __name__ == "__main__":
    unittest.main()
