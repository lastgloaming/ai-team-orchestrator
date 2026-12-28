"""Strict regression tests for StateManager rollback, swaps, and crash recovery."""
import hashlib
import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.dont_write_bytecode = True
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from orchestrator import upgrade_rollback as U  # noqa: E402


def full_layout(root):
    """Return exact (files_map, dirs_list) excluding reserved snapshot/audit/journal paths."""
    files = {}
    dirs = []
    for base, subdirs, names in os.walk(root):
        if os.path.abspath(base) == os.path.abspath(root):
            subdirs[:] = sorted(d for d in subdirs if d not in U.EXCLUDED_DIRS)
        else:
            subdirs.sort()
        for d in subdirs:
            dirs.append(os.path.relpath(os.path.join(base, d), root))
        for name in sorted(names):
            if os.path.abspath(base) == os.path.abspath(root) and name in U.EXCLUDED_FILES:
                continue
            path = os.path.join(base, name)
            data = Path(path).read_bytes()
            files[os.path.relpath(path, root)] = (len(data), hashlib.sha256(data).hexdigest())
    return files, sorted(dirs)


class StateManagerRollbackTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state = os.path.join(self.tmp.name, "state")
        os.makedirs(self.state)

    def tearDown(self):
        self.tmp.cleanup()

    def seed(self):
        Path(self.state, "queue").write_bytes(b"original-queue-bytes")
        os.makedirs(os.path.join(self.state, "nested", "sub"))
        Path(self.state, "nested", "sub", "item.bin").write_bytes(b"\x00\x01nested-payload\xff")
        os.makedirs(os.path.join(self.state, "empty_dir"))
        manager = U.StateManager(self.state)
        manager.set_version(1)
        return manager

    def test_auto_rollback_file_replaced_by_directory_and_dir_replaced_by_file(self):
        manager = self.seed()
        before_files, before_dirs = full_layout(self.state)

        def swap_and_fail(root):
            # Replace regular file 'queue' with directory containing child file
            q = Path(root, "queue")
            q.unlink()
            q.mkdir()
            (q / "pending").write_bytes(b"v2-child")
            # Replace directory 'nested' with regular file of the same name
            import shutil
            shutil.rmtree(Path(root, "nested"))
            Path(root, "nested").write_bytes(b"now-a-file")
            # Remove empty_dir and add orphan nested directory + file
            os.rmdir(Path(root, "empty_dir"))
            orphan = Path(root, "orphan_dir", "deep")
            orphan.mkdir(parents=True)
            (orphan / "extra.txt").write_bytes(b"orphan")
            raise RuntimeError("synthetic swap failure")

        result = manager.upgrade(2, [swap_and_fail])
        self.assertEqual(result["status"], "ROLLED_BACK")
        self.assertEqual(result["version"], 1)
        self.assertEqual(result["error"], "RuntimeError")
        self.assertTrue(Path(self.state, "queue").is_file())
        self.assertEqual(Path(self.state, "queue").read_bytes(), b"original-queue-bytes")
        self.assertTrue(Path(self.state, "nested", "sub", "item.bin").is_file())
        self.assertTrue(Path(self.state, "empty_dir").is_dir())
        self.assertFalse(Path(self.state, "orphan_dir").exists())
        self.assertEqual(full_layout(self.state), (before_files, before_dirs))
        self.assertFalse(manager.has_pending_restore())

    def test_manual_rollback_reverses_file_and_directory_swaps(self):
        manager = self.seed()
        before_files, before_dirs = full_layout(self.state)
        manager.snapshot("v1-clean")

        def swap_and_succeed(root):
            import shutil
            q = Path(root, "queue")
            q.unlink()
            q.mkdir()
            (q / "entry").write_bytes(b"v2")
            shutil.rmtree(Path(root, "nested"))
            Path(root, "nested").write_bytes(b"flattened")
            (Path(root, "extra_dir")).mkdir()

        self.assertEqual(manager.upgrade(2, [swap_and_succeed])["status"], "UPGRADED")
        self.assertEqual(manager.version(), 2)
        self.assertTrue(Path(self.state, "queue").is_dir())
        self.assertTrue(Path(self.state, "nested").is_file())

        rolled = manager.rollback("v1-clean", operator="op-1", reason="revert swaps")
        self.assertEqual(rolled["status"], "ROLLED_BACK")
        self.assertEqual(rolled["version"], 1)
        self.assertEqual(full_layout(self.state), (before_files, before_dirs))
        self.assertIn("ROLLBACK", [a["event"] for a in manager.audit()])

    def test_interrupted_auto_rollback_recovers_on_restart(self):
        for crash_point in ("after_stage", "after_journal", "after_clear", "during_switch"):
            with self.subTest(crash_point=crash_point):
                with tempfile.TemporaryDirectory() as root:
                    state = os.path.join(root, "state")
                    os.makedirs(state)
                    Path(state, "queue").write_bytes(b"orig-q")
                    os.makedirs(os.path.join(state, "sub"))
                    Path(state, "sub", "data.bin").write_bytes(b"orig-sub")
                    base = U.StateManager(state)
                    base.set_version(1)
                    before = full_layout(state)

                    def fail_with_swap(s):
                        q = Path(s, "queue")
                        q.unlink()
                        q.mkdir()
                        (q / "child").write_bytes(b"new")
                        raise RuntimeError("boom")

                    crashing = U.StateManager(state, crash_at=crash_point)
                    with self.assertRaises(U.RestoreInterrupted):
                        crashing.upgrade(2, [fail_with_swap])

                    inspect = U.StateManager(state, auto_recover=False)
                    self.assertTrue(inspect.has_pending_restore())
                    with self.assertRaises(U.UpgradeError):
                        inspect.upgrade(3, [])
                    rec = inspect.recover()
                    self.assertEqual(rec["status"], "RECOVERED")
                    self.assertEqual(rec["version"], 1)
                    self.assertEqual(full_layout(state), before)
                    self.assertFalse(inspect.has_pending_restore())
                    self.assertFalse(os.path.exists(inspect.staging_dir))
                    self.assertIn("RESTORE_RECOVERED", [a["event"] for a in inspect.audit()])

    def test_interrupted_manual_rollback_auto_recovers_on_new_instance(self):
        manager = self.seed()
        before = full_layout(self.state)
        manager.snapshot("snap-1")
        Path(self.state, "queue").unlink()
        Path(self.state, "queue").mkdir()
        Path(self.state, "queue", "v2").write_bytes(b"new")
        manager.set_version(2)

        crashing = U.StateManager(self.state, crash_at="during_switch")
        with self.assertRaises(U.RestoreInterrupted):
            crashing.rollback("snap-1", operator="op-1", reason="crash drill")

        restarted = U.StateManager(self.state)
        self.assertFalse(restarted.has_pending_restore())
        self.assertEqual(restarted.version(), 1)
        self.assertEqual(full_layout(self.state), before)
        self.assertIn("RESTORE_RECOVERED", [a["event"] for a in restarted.audit()])

    def test_invalid_snapshots_preserve_current_state_and_audit_refusal(self):
        manager = self.seed()
        manager.snapshot("good-1")
        manager.snapshot("good-2")
        manager.snapshot("good-3")
        Path(self.state, "queue").write_bytes(b"v2-live-data")
        manager.set_version(2)
        current = full_layout(self.state)

        # 1) Corrupt manifest
        Path(self.state, "snapshots", "good-1", U.MANIFEST).write_bytes(b"{not-json")
        with self.assertRaises(U.SnapshotInvalid):
            manager.rollback("good-1", operator="op", reason="corrupt manifest")
        self.assertEqual(full_layout(self.state), current)

        # 2) Missing snapshot file
        Path(self.state, "snapshots", "good-2", "files", "queue").unlink()
        with self.assertRaises(U.SnapshotInvalid):
            manager.rollback("good-2", operator="op", reason="missing file")
        self.assertEqual(full_layout(self.state), current)

        # 3) Tampered snapshot file
        Path(self.state, "snapshots", "good-3", "files", "queue").write_bytes(b"tampered")
        with self.assertRaises(U.SnapshotInvalid):
            manager.rollback("good-3", operator="op", reason="tampered file")
        self.assertEqual(full_layout(self.state), current)

        # 4) Missing snapshot id
        with self.assertRaises(U.SnapshotInvalid):
            manager.rollback("nonexistent", operator="op", reason="missing id")
        self.assertEqual(full_layout(self.state), current)

        refused = [a for a in manager.audit() if a["event"] == "ROLLBACK_REFUSED"]
        self.assertEqual(len(refused), 4)
        self.assertTrue(all(a["state_unchanged"] is True for a in refused))



    def test_after_stage_interruption_auto_recovers_without_manual_rollback(self):
        manager = self.seed()
        before = full_layout(self.state)

        def fail_with_corruption(s):
            q = Path(s, "queue")
            q.unlink()
            q.mkdir()
            (q / "half").write_bytes(b"corrupt")
            raise RuntimeError("boom")

        crashing = U.StateManager(self.state, crash_at="after_stage")
        with self.assertRaises(U.RestoreInterrupted):
            crashing.upgrade(2, [fail_with_corruption])

        restarted = U.StateManager(self.state)
        self.assertFalse(restarted.has_pending_restore())
        self.assertFalse(os.path.exists(restarted.staging_dir))
        self.assertEqual(restarted.version(), 1)
        self.assertEqual(full_layout(self.state), before)
        self.assertIn("RESTORE_RECOVERED", [a["event"] for a in restarted.audit()])

    def test_repeated_interruption_during_recovery_converges_cleanly(self):
        manager = self.seed()
        before = full_layout(self.state)

        def fail_with_swap(s):
            q = Path(s, "queue")
            q.unlink()
            q.mkdir()
            (q / "child").write_bytes(b"partial")
            raise RuntimeError("upgrade boom")

        with self.assertRaises(U.RestoreInterrupted):
            U.StateManager(self.state, crash_at="after_stage").upgrade(2, [fail_with_swap])
        with self.assertRaises(U.RestoreInterrupted):
            U.StateManager(self.state, crash_at="after_clear")
        with self.assertRaises(U.RestoreInterrupted):
            U.StateManager(self.state, crash_at="during_switch")

        recovered = U.StateManager(self.state)
        self.assertFalse(recovered.has_pending_restore())
        self.assertFalse(os.path.exists(recovered.staging_dir))
        self.assertEqual(recovered.version(), 1)
        self.assertEqual(full_layout(self.state), before)
        self.assertIn("RESTORE_RECOVERED", [a["event"] for a in recovered.audit()])


if __name__ == "__main__":
    unittest.main()
