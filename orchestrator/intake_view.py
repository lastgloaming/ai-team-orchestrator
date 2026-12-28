"""Read-only view of staged intake records for the v1 task platform.

The read-only comment intake keeps comment ids, digests and timestamps, never bodies.
This module projects that ledger for platform operators without writing to it, without
creating tasks, and without any transport. Runtime activation stays off: every view
reports delivery as blocked and execution as unverified.
"""
from __future__ import annotations

import hashlib
import json
import os
import stat

from . import control_ingest
from .platform_io import acquire_lock, open_lock_file, open_readonly_nofollow, release_lock

VIEW_VERSION = "p8-intake-view-1"


def _scope(repo, pr):
    if (not isinstance(repo, str) or not control_ingest.REPOSITORY.fullmatch(repo)
            or repo.split("/")[1] in {".", ".."} or type(pr) is not int or pr <= 0):
        raise control_ingest.ScopeError("explicit owner/repository and positive pull request number required")


def _unconfirmed(repo, pr, why):
    return {"view": VIEW_VERSION, "repository": repo, "pr": pr, "status": "UNCONFIRMED", "reason": why,
            "comments": [], "checkpoint": None, "locks": [], "platform_action": "NONE",
            "delivery": "BLOCKED", "execution": "UNVERIFIED", "bodies_stored": False}


def _read_records(directory):
    """Validate committed tier files without repairing anything. -> (records, None) or (None, why)."""
    names = os.listdir(directory)
    if any(name.endswith(".tmp") for name in names):
        return None, "uncommitted rotation present; intake recovery required"
    nums = sorted(int(m.group(1)) for name in names if (m := control_ingest.TIER_RE.match(name)))
    if not nums:
        return None, "intake ledger has no tier files"
    if nums != list(range(1, len(nums) + 1)):
        return None, "tier numbering gap"
    records, last_seq, prev_bytes = [], 0, None
    for n in nums:
        path = os.path.join(directory, f"tier-{n:06d}.jsonl")
        info = os.lstat(path)
        if not stat.S_ISREG(info.st_mode):
            return None, f"tier {n} is not a regular file"
        active = n == nums[-1]
        if not active and info.st_mode & 0o222:
            return None, f"sealed tier {n} still writable; intake recovery required"
        fd = open_readonly_nofollow(path)
        try:
            with os.fdopen(fd, "rb") as fh:
                raw = fh.read()
        except OSError:
            return None, f"tier {n} unreadable"
        lines = raw.split(b"\n")
        if lines.pop():
            return None, f"tier {n} has a torn tail; intake recovery required"
        for i, line in enumerate(lines):
            try:
                rec = json.loads(line)
                ok = isinstance(rec, dict) and rec.get("h") == control_ingest._h(rec)
            except (ValueError, KeyError, TypeError):
                ok = False
            if not ok:
                return None, f"tier {n} line {i + 1} corrupt"
            if type(rec.get("seq")) is not int or rec["seq"] != last_seq + 1:
                return None, f"tier {n} sequence break"
            last_seq = rec["seq"]
            if rec.get("type") == "TIER":
                data = rec.get("data")
                if (i != 0 or n == 1 or not isinstance(data, dict) or data.get("prev") != n - 1
                        or data.get("prev_sha256") != hashlib.sha256(prev_bytes).hexdigest()):
                    return None, f"tier {n} header does not seal tier {n - 1}"
                continue
            if i == 0 and n > 1:
                return None, f"tier {n} missing header"
            if rec.get("type") not in {"EVENT", "CHECKPOINT", "LOCK"} or not isinstance(rec.get("data"), dict):
                return None, f"tier {n} line {i + 1} has an unknown record"
            if "key" not in rec or (rec["type"] == "EVENT" and type(rec["data"].get("id")) is not int):
                return None, f"tier {n} line {i + 1} has an unknown record"
            records.append(rec)
        prev_bytes = raw
    return records, None


def read_intake_ledger(directory, *, repo, pr):
    """Project an existing intake ledger directory. Never creates, repairs or locks for writing."""
    _scope(repo, pr)
    if not isinstance(directory, (str, os.PathLike)) or not os.path.isdir(directory) or os.path.islink(directory):
        return _unconfirmed(repo, pr, "intake ledger directory missing")
    lock_path = os.path.join(directory, ".lock")
    lock_fd = None
    try:
        if os.path.lexists(lock_path):
            if not stat.S_ISREG(os.lstat(lock_path).st_mode):
                return _unconfirmed(repo, pr, "intake lock is not a regular file")
            lock_fd = open_lock_file(lock_path, readonly=True)
            acquire_lock(lock_fd, shared=True)
        records, why = _read_records(directory)
    except OSError as exc:
        return _unconfirmed(repo, pr, f"intake ledger unreadable: {exc.__class__.__name__}")
    finally:
        if lock_fd is not None:
            release_lock(lock_fd)
            os.close(lock_fd)
    if why:
        return _unconfirmed(repo, pr, why)
    return project_intake_state(control_ingest.TieredLog._state(records), repo=repo, pr=pr)


def project_intake_state(state, *, repo, pr):
    """Project an intake state mapping (as returned by TieredLog.state) without side effects."""
    _scope(repo, pr)
    if not isinstance(state, dict) or not isinstance(state.get("events"), dict) \
            or not isinstance(state.get("locks"), list):
        return _unconfirmed(repo, pr, "intake state malformed")
    comments = []
    for key, data in state["events"].items():
        if (not isinstance(data, dict) or type(data.get("id")) is not int or data["id"] <= 0
                or key != data["id"] or not isinstance(data.get("digest"), str)
                or len(data["digest"]) != 64 or any(c not in "0123456789abcdef" for c in data["digest"])):
            return _unconfirmed(repo, pr, "intake event malformed")
        comments.append({"id": data["id"], "digest": data["digest"],
                         "created_at": data.get("created_at"), "updated_at": data.get("updated_at")})
    comments.sort(key=lambda c: c["id"])
    locks = []
    for lock in state["locks"]:
        if not isinstance(lock, dict) or not isinstance(lock.get("why"), str):
            return _unconfirmed(repo, pr, "intake lock record malformed")
        locks.append(lock["why"])
    checkpoint = state.get("checkpoint")
    summary = None
    if checkpoint is not None:
        if not isinstance(checkpoint, dict):
            return _unconfirmed(repo, pr, "intake checkpoint malformed")
        summary = {k: checkpoint.get(k) for k in ("per_page", "page", "first_id", "last_id", "ids_sha256")}
    return {"view": VIEW_VERSION, "repository": repo, "pr": pr,
            "status": "LOCKED" if locks else "STAGED",
            "reason": locks[0] if locks else "staged intake records; bodies are not stored by intake",
            "comments": comments, "checkpoint": summary, "locks": locks,
            "platform_action": "NONE", "delivery": "BLOCKED", "execution": "UNVERIFIED",
            "bodies_stored": False}
