"""Offline version markers, snapshot backups, upgrade with automatic rollback, and manual rollback.

Standard library only. Operates on a local state directory. It opens no network
connection and does not change any live transport, publication or billing switch.
Snapshots record the exact size and SHA-256 of every file. A rollback restores only a
snapshot whose manifest and files verify; otherwise it is refused and current state is
left untouched.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import stat

from .delivery import AppendLog, atomic_write, canonical

VERSION_FILE = "VERSION"
MANIFEST = "snapshot_manifest.json"
SNAPSHOT_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")
EXCLUDED_DIRS = {"snapshots"}


class UpgradeError(Exception):
    pass


class SnapshotInvalid(UpgradeError):
    """Snapshot missing or tampered. Rollback refused."""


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
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class StateManager:
    def __init__(self, state_dir):
        self.state = os.path.abspath(state_dir)
        os.makedirs(self.state, exist_ok=True)
        self.snapshots = os.path.join(self.state, "snapshots")
        self.audit_log = AppendLog(os.path.join(self.state, "upgrade_audit.jsonl"))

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
        for base, dirs, files in os.walk(root):
            dirs[:] = sorted(d for d in dirs if not (base == root and d in EXCLUDED_DIRS))
            for name in sorted(files):
                path = os.path.join(base, name)
                rel = os.path.relpath(path, root)
                if rel == "upgrade_audit.jsonl" and root == self.state:
                    continue
                if not stat.S_ISREG(os.lstat(path).st_mode):
                    raise UpgradeError("state contains a non-regular file")
                found.append(rel)
        return found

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
            shutil.rmtree(staging)
        os.makedirs(os.path.join(staging, "files"))
        entries = self.inventory()
        for entry in entries:
            src = os.path.join(self.state, entry["path"])
            dst = os.path.join(staging, "files", entry["path"])
            os.makedirs(os.path.dirname(dst), exist_ok=True)
            with open(src, "rb") as fh:
                data = fh.read()
            atomic_write(dst, data)
        manifest = {"snapshot_id": snapshot_id, "version": self.version(), "files": entries}
        manifest["manifest_sha256"] = hashlib.sha256(canonical(manifest)).hexdigest()
        atomic_write(os.path.join(staging, MANIFEST), canonical(manifest))
        os.replace(staging, target)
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
            if (not isinstance(rel, str) or rel.startswith("/") or ".." in rel.split("/")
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
        manifest["manifest_sha256"] = recorded
        return manifest

    def _restore(self, manifest):
        source = os.path.join(self.snapshots, manifest["snapshot_id"], "files")
        wanted = {entry["path"]: entry for entry in manifest["files"]}
        for rel in self._files(self.state):
            if rel not in wanted:
                os.remove(os.path.join(self.state, rel))
        for rel, entry in wanted.items():
            dst = os.path.join(self.state, rel)
            os.makedirs(os.path.dirname(dst), exist_ok=True)
            with open(os.path.join(source, rel), "rb") as fh:
                atomic_write(dst, fh.read())
        current = {entry["path"]: entry for entry in self.inventory()}
        mismatches = sorted(rel for rel in set(current) | set(wanted)
                            if current.get(rel) != wanted.get(rel))
        if mismatches:
            raise UpgradeError("restore verification failed")
        return len(wanted)

    # --- upgrade
    def upgrade(self, target_version, steps, *, snapshot_id=None):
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
            restored = self._restore(verified)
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
        restored = self._restore(manifest)
        self.audit_log.append("AUDIT", {"event": "ROLLBACK", "snapshot_id": snapshot_id,
                                        "operator": operator.strip(), "reason": reason.strip(),
                                        "version": self.version(), "files_verified": restored})
        return {"status": "ROLLED_BACK", "version": self.version(), "snapshot_id": snapshot_id,
                "files_verified": restored}

    def audit(self):
        return [r["data"] for r in self.audit_log.records()]
