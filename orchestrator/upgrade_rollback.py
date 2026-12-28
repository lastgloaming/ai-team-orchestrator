"""Offline version markers, snapshot backups, upgrade with automatic rollback, and manual rollback.

Standard library only. Operates on a local state directory. It opens no network
connection and does not change any live transport, publication or billing switch.
Snapshots record the exact size and SHA-256 of every file and directory layout.
Restore rebuilds and verifies the full snapshot in an independent staging directory
before switching state, with a persisted journal so interrupted restores finish
cleanly on restart. A rollback restores only a snapshot whose manifest and files
verify; otherwise it is refused and current state is left untouched.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import stat

from .delivery import AppendLog, atomic_write, canonical
from .platform_io import atomic_replace, fsync_dir, normalize_relpath

VERSION_FILE = "VERSION"
MANIFEST = "snapshot_manifest.json"
RESTORE_JOURNAL = ".restore_journal.json"
RESTORE_STAGING = ".restore_staging"
SNAPSHOT_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")
EXCLUDED_DIRS = {"snapshots", RESTORE_STAGING}
EXCLUDED_FILES = {"upgrade_audit.jsonl", "upgrade_audit.jsonl.tmp",
                  RESTORE_JOURNAL, RESTORE_JOURNAL + ".tmp"}


class UpgradeError(Exception):
    pass


class SnapshotInvalid(UpgradeError):
    """Snapshot missing or tampered. Rollback refused."""


class RestoreInterrupted(Exception):
    """Test hook: simulated process death during restore."""


def _sha256_file(path):
    h = hashlib.sha256()
    size = 0
    with open(path, "rb") as fh:
        while True:
            chunk = fh.read(1 << 16)
            if not chunk:
                break
            h.update(chunk)
            size += len(chunk)
    return size, h.hexdigest()


def _fsync_dir(path):
    fsync_dir(path)


def _remove_entry(path):
    info = os.lstat(path)
    if stat.S_ISDIR(info.st_mode) and not stat.S_ISLNK(info.st_mode):
        def _chmod_retry(func, target, _exc):
            parent = os.path.dirname(target)
            if os.path.exists(parent):
                os.chmod(parent, os.stat(parent).st_mode | 0o700)
            if os.path.exists(target) and not os.path.islink(target):
                os.chmod(target, os.stat(target).st_mode | 0o700)
            func(target)
        shutil.rmtree(path, onexc=_chmod_retry)
    else:
        os.unlink(path)


class StateManager:
    def __init__(self, state_dir, *, crash_at=None, auto_recover=True):
        self.state = os.path.abspath(state_dir)
        os.makedirs(self.state, exist_ok=True)
        self.snapshots = os.path.join(self.state, "snapshots")
        self.journal_path = os.path.join(self.state, RESTORE_JOURNAL)
        self.staging_dir = os.path.join(self.state, RESTORE_STAGING)
        self.audit_log = AppendLog(os.path.join(self.state, "upgrade_audit.jsonl"))
        self.crash_at = crash_at
        if auto_recover and (self.has_pending_restore() or os.path.exists(self.staging_dir)):
            self.recover()

    def _crash(self, point):
        if self.crash_at == point:
            raise RestoreInterrupted(point)

    def has_pending_restore(self):
        return os.path.isfile(self.journal_path)

    # --- version
    def version(self):
        path = os.path.join(self.state, VERSION_FILE)
        if not os.path.exists(path):
            return 0
        with open(path, "rb") as fh:
            raw = fh.read().decode("ascii").strip()
        if not raw.isdigit():
            raise UpgradeError("version marker corrupt")
        return int(raw)

    def set_version(self, version):
        if type(version) is not int or version < 0:
            raise UpgradeError("version must be a non-negative integer")
        atomic_write(os.path.join(self.state, VERSION_FILE), f"{version}\n".encode())

    # --- inventory
    def _files(self, root):
        found = []
        is_state = os.path.abspath(root) == self.state
        for base, dirs, files in os.walk(root):
            dirs[:] = sorted(d for d in dirs if not (is_state and base == root and d in EXCLUDED_DIRS))
            for name in sorted(files):
                if is_state and base == root and name in EXCLUDED_FILES:
                    continue
                path = os.path.join(base, name)
                if not stat.S_ISREG(os.lstat(path).st_mode):
                    raise UpgradeError("state contains a non-regular file")
                found.append(normalize_relpath(os.path.relpath(path, root)))
        return found

    def _dirs(self, root):
        found = []
        is_state = os.path.abspath(root) == self.state
        for base, dirs, _ in os.walk(root):
            dirs[:] = sorted(d for d in dirs if not (is_state and base == root and d in EXCLUDED_DIRS))
            for name in dirs:
                path = os.path.join(base, name)
                if os.path.islink(path):
                    raise UpgradeError("state contains a symlink directory")
                found.append(normalize_relpath(os.path.relpath(path, root)))
        return sorted(found)

    def inventory(self, root=None):
        root = root or self.state
        out = []
        for rel in self._files(root):
            size, digest = _sha256_file(os.path.join(root, rel))
            out.append({"path": rel, "size": size, "sha256": digest})
        return out

    # --- snapshots
    def snapshot(self, snapshot_id):
        if not isinstance(snapshot_id, str) or not SNAPSHOT_ID.fullmatch(snapshot_id) or snapshot_id in {".", ".."}:
            raise UpgradeError("invalid snapshot id")
        target = os.path.join(self.snapshots, snapshot_id)
        if os.path.exists(target):
            raise UpgradeError("snapshot id already exists")
        staging = target + ".partial"
        if os.path.exists(staging):
            _remove_entry(staging)
        files_root = os.path.join(staging, "files")
        os.makedirs(files_root)
        dirs = self._dirs(self.state)
        for rel_dir in dirs:
            os.makedirs(os.path.join(files_root, rel_dir), exist_ok=True)
        entries = self.inventory()
        for entry in entries:
            src = os.path.join(self.state, entry["path"])
            dst = os.path.join(files_root, entry["path"])
            os.makedirs(os.path.dirname(dst), exist_ok=True)
            with open(src, "rb") as fh:
                data = fh.read()
            atomic_write(dst, data)
        manifest = {"snapshot_id": snapshot_id, "version": self.version(), "files": entries, "dirs": dirs}
        manifest["manifest_sha256"] = hashlib.sha256(canonical(manifest)).hexdigest()
        atomic_write(os.path.join(staging, MANIFEST), canonical(manifest))
        atomic_replace(staging, target)
        _fsync_dir(self.snapshots)
        self.audit_log.append("AUDIT", {"event": "SNAPSHOT", "snapshot_id": snapshot_id,
                                        "version": manifest["version"], "files": len(entries)})
        return manifest

    def verify_snapshot(self, snapshot_id):
        if not isinstance(snapshot_id, str) or not SNAPSHOT_ID.fullmatch(snapshot_id):
            raise SnapshotInvalid("invalid snapshot id")
        target = os.path.join(self.snapshots, snapshot_id)
        manifest_path = os.path.join(target, MANIFEST)
        if not os.path.isdir(target) or not os.path.isfile(manifest_path):
            raise SnapshotInvalid("snapshot missing")
        try:
            with open(manifest_path, "rb") as fh:
                manifest = json.loads(fh.read())
            recorded = manifest.pop("manifest_sha256")
            if hashlib.sha256(canonical(manifest)).hexdigest() != recorded:
                raise SnapshotInvalid("snapshot manifest digest mismatch")
            if manifest.get("snapshot_id") != snapshot_id or not isinstance(manifest.get("files"), list):
                raise SnapshotInvalid("snapshot manifest malformed")
        except (ValueError, KeyError, TypeError, AttributeError):
            raise SnapshotInvalid("snapshot manifest unreadable") from None
        listed = set()
        for entry in manifest["files"]:
            rel = entry.get("path") if isinstance(entry, dict) else None
            if (not isinstance(rel, str) or not rel or rel.startswith("/") or ".." in rel.split("/")
                    or type(entry.get("size")) is not int or not isinstance(entry.get("sha256"), str)):
                raise SnapshotInvalid("snapshot manifest entry invalid")
            path = os.path.join(target, "files", rel)
            if not os.path.isfile(path) or os.path.islink(path):
                raise SnapshotInvalid("snapshot file missing: " + rel)
            size, digest = _sha256_file(path)
            if size != entry["size"] or digest != entry["sha256"]:
                raise SnapshotInvalid("snapshot file mismatch: " + rel)
            listed.add(rel)
        files_root = os.path.join(target, "files")
        present = set(self._files(files_root)) if os.path.isdir(files_root) else set()
        if present != listed:
            raise SnapshotInvalid("snapshot contains unlisted files")
        if "dirs" in manifest:
            dirs = manifest["dirs"]
            if not isinstance(dirs, list) or any(
                    not isinstance(d, str) or not d or d.startswith("/") or ".." in d.split("/") for d in dirs):
                raise SnapshotInvalid("snapshot manifest dirs invalid")
            present_dirs = self._dirs(files_root) if os.path.isdir(files_root) else []
            if present_dirs != sorted(set(dirs)):
                raise SnapshotInvalid("snapshot directory layout mismatch")
        manifest["manifest_sha256"] = recorded
        return manifest

    def _expected_dirs(self, manifest):
        if "dirs" in manifest:
            return sorted(set(manifest["dirs"]))
        dirs = set()
        for entry in manifest["files"]:
            cur = os.path.dirname(entry["path"])
            while cur:
                dirs.add(cur)
                cur = os.path.dirname(cur)
        return sorted(dirs)

    def _verify_tree(self, root, manifest):
        wanted = {entry["path"]: entry for entry in manifest["files"]}
        current = {entry["path"]: entry for entry in self.inventory(root)}
        mismatches = sorted(rel for rel in set(current) | set(wanted)
                            if current.get(rel) != wanted.get(rel))
        if mismatches:
            raise UpgradeError("restore file verification failed")
        expected_dirs = self._expected_dirs(manifest)
        actual_dirs = self._dirs(root)
        if actual_dirs != expected_dirs:
            raise UpgradeError("restore directory verification failed")
        for rel in wanted:
            path = os.path.join(root, rel)
            if not stat.S_ISREG(os.lstat(path).st_mode):
                raise UpgradeError("restored path is not a regular file: " + rel)
        for rel_dir in expected_dirs:
            path = os.path.join(root, rel_dir)
            if not stat.S_ISDIR(os.lstat(path).st_mode) or stat.S_ISLNK(os.lstat(path).st_mode):
                raise UpgradeError("restored path is not a directory: " + rel_dir)
        return len(wanted)

    def _stage_snapshot(self, manifest):
        source = os.path.join(self.snapshots, manifest["snapshot_id"], "files")
        if os.path.exists(self.staging_dir):
            _remove_entry(self.staging_dir)
        os.makedirs(self.staging_dir)
        for rel_dir in self._expected_dirs(manifest):
            os.makedirs(os.path.join(self.staging_dir, rel_dir), exist_ok=True)
        for entry in manifest["files"]:
            rel = entry["path"]
            dst = os.path.join(self.staging_dir, rel)
            os.makedirs(os.path.dirname(dst), exist_ok=True)
            with open(os.path.join(source, rel), "rb") as fh:
                atomic_write(dst, fh.read())
        self._verify_tree(self.staging_dir, manifest)
        _fsync_dir(self.staging_dir)

    def _restore(self, manifest, *, context=None):
        journal = {"snapshot_id": manifest["snapshot_id"],
                   "manifest_sha256": manifest["manifest_sha256"],
                   "context": context or {},
                   "phase": "staging"}
        atomic_write(self.journal_path, canonical(journal))
        _fsync_dir(self.state)
        self._stage_snapshot(manifest)
        journal["phase"] = "staged"
        atomic_write(self.journal_path, canonical(journal))
        _fsync_dir(self.state)
        self._crash("after_stage")
        journal["phase"] = "switching"
        atomic_write(self.journal_path, canonical(journal))
        _fsync_dir(self.state)
        self._crash("after_journal")
        for name in sorted(os.listdir(self.state)):
            if name in EXCLUDED_DIRS or name in EXCLUDED_FILES:
                continue
            _remove_entry(os.path.join(self.state, name))
        _fsync_dir(self.state)
        self._crash("after_clear")
        staged_names = sorted(os.listdir(self.staging_dir))
        for index, name in enumerate(staged_names):
            atomic_replace(os.path.join(self.staging_dir, name), os.path.join(self.state, name))
            if index == 0:
                self._crash("during_switch")
        _fsync_dir(self.state)
        restored = self._verify_tree(self.state, manifest)
        if os.path.exists(self.staging_dir):
            _remove_entry(self.staging_dir)
        if os.path.exists(self.journal_path):
            os.unlink(self.journal_path)
        _fsync_dir(self.state)
        return restored

    def recover(self):
        """Finish any interrupted restore recorded in the restore journal."""
        if not os.path.isfile(self.journal_path):
            if os.path.exists(self.staging_dir):
                _remove_entry(self.staging_dir)
                _fsync_dir(self.state)
            return {"status": "NOOP", "version": self.version()}
        with open(self.journal_path, "rb") as fh:
            journal = json.loads(fh.read())
        snapshot_id = journal.get("snapshot_id")
        manifest = self.verify_snapshot(snapshot_id)
        if manifest["manifest_sha256"] != journal.get("manifest_sha256"):
            raise SnapshotInvalid("restore journal manifest digest mismatch")
        restored = self._restore(manifest, context=journal.get("context"))
        self.audit_log.append("AUDIT", {"event": "RESTORE_RECOVERED", "snapshot_id": snapshot_id,
                                        "version": self.version(), "files_verified": restored})
        return {"status": "RECOVERED", "version": self.version(), "snapshot_id": snapshot_id,
                "files_verified": restored}

    # --- upgrade
    def upgrade(self, target_version, steps, *, snapshot_id=None):
        if self.has_pending_restore():
            raise UpgradeError("pending restore recovery required")
        current = self.version()
        if type(target_version) is not int or target_version <= current:
            self.audit_log.append("AUDIT", {"event": "UPGRADE_REJECTED", "from": current, "to": target_version
                                            if type(target_version) is int else None,
                                            "reason": "version must increase"})
            raise UpgradeError("target version must be greater than current version")
        if not isinstance(steps, (list, tuple)) or not all(callable(s) for s in steps):
            raise UpgradeError("migration steps must be callables")
        snapshot_id = snapshot_id or f"pre-upgrade-{current}-to-{target_version}"
        backup = self.snapshot(snapshot_id)
        self.audit_log.append("AUDIT", {"event": "UPGRADE_START", "from": current, "to": target_version,
                                        "snapshot_id": snapshot_id})
        try:
            for index, step in enumerate(steps):
                step(self.state)
                self.audit_log.append("AUDIT", {"event": "MIGRATION_STEP", "index": index})
            self.set_version(target_version)
        except Exception as exc:
            verified = self.verify_snapshot(snapshot_id)
            restored = self._restore(verified, context={"kind": "upgrade", "from": current,
                                                        "error": exc.__class__.__name__})
            self.audit_log.append("AUDIT", {"event": "UPGRADE_ROLLED_BACK", "from": current,
                                            "error": exc.__class__.__name__, "snapshot_id": snapshot_id,
                                            "files_verified": restored})
            return {"status": "ROLLED_BACK", "version": self.version(), "snapshot_id": snapshot_id,
                    "files_verified": restored, "error": exc.__class__.__name__}
        self.audit_log.append("AUDIT", {"event": "UPGRADE_DONE", "from": current, "to": target_version,
                                        "snapshot_id": snapshot_id, "files": len(backup["files"])})
        return {"status": "UPGRADED", "version": self.version(), "snapshot_id": snapshot_id}

    # --- manual rollback
    def rollback(self, snapshot_id, *, operator, reason):
        if self.has_pending_restore():
            raise UpgradeError("pending restore recovery required")
        if not isinstance(operator, str) or not operator.strip() or not isinstance(reason, str) or not reason.strip():
            raise UpgradeError("rollback requires an operator and a reason")
        before = self.inventory()
        try:
            manifest = self.verify_snapshot(snapshot_id)
        except SnapshotInvalid as exc:
            after = self.inventory()
            self.audit_log.append("AUDIT", {"event": "ROLLBACK_REFUSED", "snapshot_id": str(snapshot_id)[:64],
                                            "operator": operator.strip(), "reason": str(exc),
                                            "state_unchanged": before == after})
            raise
        restored = self._restore(manifest, context={"kind": "manual", "operator": operator.strip(),
                                                    "reason": reason.strip()})
        self.audit_log.append("AUDIT", {"event": "ROLLBACK", "snapshot_id": snapshot_id,
                                        "operator": operator.strip(), "reason": reason.strip(),
                                        "version": self.version(), "files_verified": restored})
        return {"status": "ROLLED_BACK", "version": self.version(), "snapshot_id": snapshot_id,
                "files_verified": restored}

    def audit(self):
        return [r["data"] for r in self.audit_log.records()]
