"""Offline lossless delivery, reconciliation and recovery for synthetic transports.

Standard library only. Nothing here opens a network connection or enables a live,
publication or billing switch. The engine talks only to a caller-supplied simulated
transport and simulated receiver. Original text and attachments are kept in a local
content-addressed store and are bound to the digest recorded by the read-only intake.
A send whose outcome is unknown is never repeated until the receiver has been asked
and has answered NOT_FOUND for the same idempotency key.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import stat

from .platform_io import acquire_lock, atomic_replace, fsync_dir, open_lock_file, open_readonly_nofollow, release_lock

STATES = ("STAGED", "SENDING", "UNKNOWN_OUTCOME", "RECONCILING", "ACKED",
          "RESULT_RECEIVED", "FAILED", "DEAD_LETTER")
TERMINAL = {"RESULT_RECEIVED", "FAILED", "DEAD_LETTER"}
REMOTE_FOUND = {"RECEIVED", "ACKED"}
ACK_STATUSES = {"ACKED", "REJECTED"}
RESULT_STATUSES = {"DONE", "FAILED"}
NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}")
HEX64 = re.compile(r"[0-9a-f]{64}")
ATTACHMENT_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}")
ZERO = "0" * 64


class DeliveryError(Exception):
    pass


class Denied(DeliveryError):
    """Identity, role or scope check failed. Fail closed."""


class Conflict(DeliveryError):
    """Same stable key presented with a different payload or binding."""


class BlindRetryRejected(DeliveryError):
    """A send was requested while the previous outcome is unknown or already settled."""


class DeliveryHalted(DeliveryError):
    """Outbound send or retry blocked because global halt is active."""


class IntegrityError(DeliveryError):
    """Stored or received bytes do not match their digest."""


class Crash(Exception):
    """Test hook: simulated process death at a named point."""


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def canonical(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()


def _name(value):
    return isinstance(value, str) and bool(NAME.fullmatch(value))


def _fsync_dir(path):
    fsync_dir(path)


def _write_all(fd, data):
    view = memoryview(data)
    while view:
        n = os.write(fd, view)
        if n <= 0:
            raise OSError("write returned no progress")
        view = view[n:]


def atomic_write(path, data):
    """Write a whole file via a temporary name, fsync, rename and fsync the directory."""
    directory = os.path.dirname(path)
    tmp = path + ".tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        _write_all(fd, data)
        os.fsync(fd)
    finally:
        os.close(fd)
    atomic_replace(tmp, path)
    _fsync_dir(directory)


class AppendLog:
    """Hash-chained append-only JSON lines. A torn tail is truncated on recovery."""

    def __init__(self, path):
        self.path = path

    def _read(self, repair):
        if not os.path.exists(self.path):
            return []
        with open(self.path, "rb") as fh:
            raw = fh.read()
        lines = raw.split(b"\n")
        tail = lines.pop()
        if tail:
            if not repair:
                raise IntegrityError("torn tail in " + os.path.basename(self.path))
            with open(self.path, "r+b") as fh:
                fh.truncate(len(raw) - len(tail))
                os.fsync(fh.fileno())
        records, prev = [], ZERO
        for i, line in enumerate(lines):
            try:
                rec = json.loads(line)
                body = {k: rec[k] for k in ("seq", "type", "data", "prev")}
                ok = rec["h"] == sha256(canonical(body)) and rec["prev"] == prev and rec["seq"] == i + 1
            except (ValueError, KeyError, TypeError):
                ok = False
            if not ok:
                raise IntegrityError(f"{os.path.basename(self.path)} line {i + 1} corrupt")
            prev = rec["h"]
            records.append(rec)
        return records

    def records(self):
        return self._read(repair=False)

    def recover(self):
        return self._read(repair=True)

    def append(self, rtype, data):
        records = self._read(repair=True)
        prev = records[-1]["h"] if records else ZERO
        body = {"seq": len(records) + 1, "type": rtype, "data": data, "prev": prev}
        rec = dict(body, h=sha256(canonical(body)))
        fd = os.open(self.path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
        try:
            _write_all(fd, canonical(rec) + b"\n")
            os.fsync(fd)
        finally:
            os.close(fd)
        return rec


class ContentStore:
    """Content-addressed bytes. Reads re-hash and refuse tampered objects."""

    def __init__(self, directory):
        self.dir = directory
        os.makedirs(directory, exist_ok=True)

    def _path(self, digest):
        if not isinstance(digest, str) or not HEX64.fullmatch(digest):
            raise IntegrityError("invalid content digest")
        return os.path.join(self.dir, digest)

    def put(self, data):
        if not isinstance(data, bytes):
            raise DeliveryError("content must be bytes")
        digest = sha256(data)
        path = self._path(digest)
        if os.path.exists(path):
            self.get(digest)
            return digest
        atomic_write(path, data)
        return digest

    def get(self, digest):
        path = self._path(digest)
        try:
            fd = open_readonly_nofollow(path)
        except FileNotFoundError:
            raise IntegrityError("content missing") from None
        try:
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                raise IntegrityError("content is not a regular file")
            with os.fdopen(fd, "rb") as fh:
                fd = None
                data = fh.read()
        finally:
            if fd is not None:
                os.close(fd)
        if sha256(data) != digest:
            raise IntegrityError("content digest mismatch")
        return data


def split_chunks(data, chunk_size):
    if type(chunk_size) is not int or chunk_size <= 0:
        raise DeliveryError("chunk size must be a positive integer")
    if not data:
        return [b""]
    return [data[i:i + chunk_size] for i in range(0, len(data), chunk_size)]


def chunk_manifest(data, chunk_size):
    parts = split_chunks(data, chunk_size)
    return {"sha256": sha256(data), "size": len(data), "chunk_size": chunk_size, "count": len(parts),
            "chunks": [sha256(p) for p in parts]}


class ChunkBuffer:
    """Collect chunks in any order. Identical duplicates are ignored; differing duplicates conflict."""

    def __init__(self, manifest):
        self.manifest = manifest
        self.parts = {}

    def add(self, index, data, digest):
        count = self.manifest["count"]
        if type(index) is not int or not 0 <= index < count:
            raise IntegrityError("chunk index out of range")
        if not isinstance(data, bytes) or sha256(data) != digest or digest != self.manifest["chunks"][index]:
            raise IntegrityError("chunk digest mismatch")
        if index in self.parts:
            if self.parts[index] != data:
                raise Conflict("duplicate chunk differs")
            return "DUPLICATE"
        self.parts[index] = data
        return "NEW"

    def complete(self):
        return len(self.parts) == self.manifest["count"]

    def assemble(self):
        if not self.complete():
            raise IntegrityError("chunks incomplete")
        data = b"".join(self.parts[i] for i in range(self.manifest["count"]))
        if len(data) != self.manifest["size"] or sha256(data) != self.manifest["sha256"]:
            raise IntegrityError("reassembled content digest mismatch")
        return data


class Policy:
    """Explicit allow-list. Anything not listed is denied."""

    def __init__(self, rules):
        self.rules = rules if isinstance(rules, dict) else {}

    def check(self, sender, recipient, role, scope, action):
        if not all(_name(v) for v in (sender, recipient, role, scope, action)):
            raise Denied("identity fields must be explicit names")
        sender_rule = self.rules.get(sender)
        if not isinstance(sender_rule, dict):
            raise Denied("sender not authorized")
        for field, value in (("roles", role), ("recipients", recipient), ("scopes", scope), ("actions", action)):
            allowed = sender_rule.get(field)
            if not isinstance(allowed, list) or value not in allowed:
                raise Denied(f"{field[:-1]} not authorized")
        return True


class DeliveryEngine:
    def __init__(self, directory, policy, *, chunk_size=1024, crash_at=None, max_attempts=3, halt_file=None):
        if type(chunk_size) is not int or chunk_size <= 0:
            raise DeliveryError("chunk size must be a positive integer")
        self.dir = directory
        os.makedirs(directory, exist_ok=True)
        self.policy = policy if isinstance(policy, Policy) else Policy(policy)
        self.chunk_size = chunk_size
        self.crash_at = crash_at
        self.max_attempts = max_attempts
        self.store = ContentStore(os.path.join(directory, "objects"))
        self.wal = AppendLog(os.path.join(directory, "wal.jsonl"))
        self.audit_log = AppendLog(os.path.join(directory, "audit.jsonl"))
        self.halt_file = halt_file
        self._lock_fd = None

    # --- locking and crash hook
    def _lock(self):
        fd = open_lock_file(os.path.join(self.dir, ".lock"))
        acquire_lock(fd, shared=False)
        return fd

    def _unlock(self, fd):
        release_lock(fd)
        os.close(fd)

    def _crash(self, point):
        if self.crash_at == point:
            raise Crash(point)

    def _audit(self, event, delivery_id=None, **detail):
        safe = {k: v for k, v in detail.items() if k not in {"token", "secret", "password", "credential"}}
        self.audit_log.append("AUDIT", {"event": event, "delivery_id": delivery_id, "detail": safe})

    def audit(self):
        return [r["data"] for r in self.audit_log.records()]

    # --- state from WAL
    def _deliveries(self):
        out = {}
        for rec in self.wal.recover():
            d = rec["data"]
            if rec["type"] == "STAGE":
                out[d["delivery_id"]] = dict(d, state="STAGED", attempts=0, retry_allowed=False,
                                             ack=None, result=None, consumed_not_found=[], history=["STAGED"])
            elif rec["type"] == "STATE":
                cur = out[d["delivery_id"]]
                cur["state"] = d["state"]
                cur["history"].append(d["state"])
                for key in ("attempts", "retry_allowed", "ack", "result", "consumed_not_found"):
                    if key in d:
                        cur[key] = d[key]
        return out

    def _set(self, delivery_id, state, **fields):
        if state not in STATES:
            raise DeliveryError("unknown state")
        self.wal.append("STATE", dict(fields, delivery_id=delivery_id, state=state))

    def status(self, delivery_id):
        fd = self._lock()
        try:
            cur = self._deliveries().get(delivery_id)
            return None if cur is None else cur["state"]
        finally:
            self._unlock(fd)

    def record(self, delivery_id):
        fd = self._lock()
        try:
            cur = self._deliveries().get(delivery_id)
            return None if cur is None else json.loads(json.dumps(cur))
        finally:
            self._unlock(fd)

    # --- content
    def _intake_digest(self, text_bytes):
        # The intake records sha256 of the comment body encoded as UTF-8 text.
        return sha256(text_bytes)

    def bind_intake_digest(self, text, intake_digest):
        data = text.encode("utf-8") if isinstance(text, str) else text
        if not isinstance(data, bytes) or not isinstance(intake_digest, str) or sha256(data) != intake_digest:
            raise IntegrityError("original text does not match intake digest")
        return True

    def _manifest_bytes(self, manifest):
        return canonical(manifest)

    # --- staging
    def stage(self, *, delivery_id, idempotency_key, sender, recipient, role, scope,
              text, attachments=None, intake_digest=None, intake_comment_id=None):
        fd = self._lock()
        try:
            try:
                self.policy.check(sender, recipient, role, scope, "stage")
            except Denied as exc:
                self._audit("DENIED", delivery_id if _name(delivery_id) else None, action="stage", reason=str(exc))
                raise
            if not _name(delivery_id) or not _name(idempotency_key):
                self._audit("DENIED", None, action="stage", reason="invalid delivery or idempotency key")
                raise Denied("invalid delivery or idempotency key")
            if isinstance(text, str):
                text_bytes = text.encode("utf-8")
            elif isinstance(text, bytes):
                text_bytes = text
                try:
                    text_bytes.decode("utf-8")
                except UnicodeDecodeError:
                    raise DeliveryError("text must be UTF-8") from None
            else:
                raise DeliveryError("text must be str or UTF-8 bytes")
            if intake_digest is not None:
                try:
                    self.bind_intake_digest(text_bytes, intake_digest)
                except IntegrityError:
                    self._audit("INTEGRITY_REJECTED", delivery_id, action="stage", reason="intake digest mismatch")
                    raise
            if intake_comment_id is not None and (type(intake_comment_id) is not int or intake_comment_id <= 0):
                raise DeliveryError("invalid intake comment id")
            items = []
            for att in attachments or []:
                if (not isinstance(att, dict) or set(att) != {"name", "data"}
                        or not isinstance(att["name"], str) or not ATTACHMENT_NAME.fullmatch(att["name"])
                        or att["name"] in {".", ".."} or not isinstance(att["data"], bytes)):
                    raise DeliveryError("invalid attachment")
                items.append(att)
            if len({a["name"] for a in items}) != len(items):
                raise DeliveryError("duplicate attachment name")

            text_digest = self.store.put(text_bytes)
            manifest = {
                "text": chunk_manifest(text_bytes, self.chunk_size),
                "attachments": [dict(chunk_manifest(a["data"], self.chunk_size), name=a["name"],
                                     content=self.store.put(a["data"])) for a in items],
                "intake_digest": intake_digest,
                "intake_comment_id": intake_comment_id,
            }
            for part in [text_bytes] + [a["data"] for a in items]:
                for chunk in split_chunks(part, self.chunk_size):
                    self.store.put(chunk)
            manifest_digest = self.store.put(self._manifest_bytes(manifest))
            payload_hash = sha256(canonical({
                "text": text_digest,
                "attachments": [[a["name"], a["content"]] for a in manifest["attachments"]],
                "sender": sender, "recipient": recipient, "role": role, "scope": scope,
                "intake_digest": intake_digest, "intake_comment_id": intake_comment_id,
            }))
            existing = self._deliveries()
            for cur in existing.values():
                if cur["delivery_id"] == delivery_id or cur["idempotency_key"] == idempotency_key:
                    same = (cur["delivery_id"] == delivery_id and cur["idempotency_key"] == idempotency_key
                            and cur["payload_hash"] == payload_hash)
                    if same:
                        self._audit("DUPLICATE", delivery_id, idempotency_key=idempotency_key)
                        return {"status": "DUPLICATE", "state": cur["state"], "delivery_id": delivery_id}
                    self._audit("CONFLICT", delivery_id, idempotency_key=idempotency_key,
                                existing_delivery_id=cur["delivery_id"])
                    raise Conflict("delivery id or idempotency key reused with different payload")
            self.wal.append("STAGE", {
                "delivery_id": delivery_id, "idempotency_key": idempotency_key, "payload_hash": payload_hash,
                "sender": sender, "recipient": recipient, "role": role, "scope": scope,
                "text_digest": text_digest, "manifest_digest": manifest_digest,
            })
            self._crash("after_stage")
            self._audit("STAGED", delivery_id, payload_hash=payload_hash, manifest=manifest_digest)
            return {"status": "STAGED", "state": "STAGED", "delivery_id": delivery_id}
        finally:
            self._unlock(fd)

    def _load(self, delivery_id):
        cur = self._deliveries().get(delivery_id)
        if cur is None:
            raise DeliveryError("unknown delivery")
        return cur

    def _authorize(self, cur, actor, action):
        try:
            self.policy.check(actor, cur["recipient"], cur["role"], cur["scope"], action)
            if actor != cur["sender"] and action in {"send", "reconcile", "retry"}:
                raise Denied("only the recorded sender may drive delivery")
        except Denied as exc:
            self._audit("DENIED", cur["delivery_id"], action=action, reason=str(exc))
            raise

    def manifest(self, delivery_id):
        fd = self._lock()
        try:
            cur = self._load(delivery_id)
            return json.loads(self.store.get(cur["manifest_digest"]))
        finally:
            self._unlock(fd)

    def restore(self, delivery_id):
        """Return original text bytes and attachments after verifying every digest."""
        fd = self._lock()
        try:
            cur = self._load(delivery_id)
            manifest = json.loads(self.store.get(cur["manifest_digest"]))
            text = self._restore_part(manifest["text"])
            if self.store.get(cur["text_digest"]) != text or sha256(text) != cur["text_digest"]:
                raise IntegrityError("text digest mismatch")
            if manifest["intake_digest"] is not None and sha256(text) != manifest["intake_digest"]:
                raise IntegrityError("restored text does not match intake digest")
            attachments = []
            for item in manifest["attachments"]:
                data = self._restore_part(item)
                if self.store.get(item["content"]) != data or sha256(data) != item["content"]:
                    raise IntegrityError("attachment digest mismatch")
                attachments.append({"name": item["name"], "data": data})
            self._audit("RESTORED", delivery_id)
            return {"text": text, "attachments": attachments}
        except IntegrityError as exc:
            self._audit("INTEGRITY_REJECTED", delivery_id, action="restore", reason=str(exc))
            raise
        finally:
            self._unlock(fd)

    def _restore_part(self, part):
        buf = ChunkBuffer(part)
        size = part["chunk_size"]
        for index, digest in enumerate(part["chunks"]):
            buf.add(index, self.store.get(digest), digest)
        data = buf.assemble()
        if part["count"] != len(split_chunks(data, size)):
            raise IntegrityError("chunk count mismatch")
        return data

    def receive_chunks(self, delivery_id, part_name, chunks):
        """Reassemble a part from chunks that may arrive out of order or repeat.

        chunks: iterable of (index, data, digest). Returns the verified bytes.
        """
        fd = self._lock()
        try:
            cur = self._load(delivery_id)
            manifest = json.loads(self.store.get(cur["manifest_digest"]))
            if part_name == "text":
                part = manifest["text"]
            else:
                found = [a for a in manifest["attachments"] if a["name"] == part_name]
                if len(found) != 1:
                    raise DeliveryError("unknown part")
                part = found[0]
            buf = ChunkBuffer(part)
            for index, data, digest in chunks:
                try:
                    outcome = buf.add(index, data, digest)
                except (IntegrityError, Conflict) as exc:
                    self._audit("INTEGRITY_REJECTED", delivery_id, action="chunk", part=part_name,
                                reason=str(exc))
                    raise
                self._audit("CHUNK", delivery_id, part=part_name, index=index, outcome=outcome)
            data = buf.assemble()
            self._audit("REASSEMBLED", delivery_id, part=part_name, sha256=sha256(data))
            return data
        finally:
            self._unlock(fd)

    # --- sending
    def _envelope(self, cur):
        manifest = json.loads(self.store.get(cur["manifest_digest"]))
        return {
            "delivery_id": cur["delivery_id"],
            "idempotency_key": cur["idempotency_key"],
            "payload_hash": cur["payload_hash"],
            "sender": cur["sender"], "recipient": cur["recipient"], "role": cur["role"], "scope": cur["scope"],
            "text": self._restore_part(manifest["text"]),
            "attachments": [{"name": a["name"], "data": self._restore_part(a)} for a in manifest["attachments"]],
        }

    def send(self, delivery_id, transport, *, actor):
        return self._send(delivery_id, transport, actor=actor, retry=False)

    def retry(self, delivery_id, transport, *, actor):
        return self._send(delivery_id, transport, actor=actor, retry=True)

    def _send(self, delivery_id, transport, *, actor, retry):
        fd = self._lock()
        try:
            cur = self._load(delivery_id)
            self._authorize(cur, actor, "retry" if retry else "send")
            from .halt import is_halted
            if is_halted(local_dir=self.dir, halt_file=self.halt_file):
                self._audit("BLOCKED_BY_HALT", delivery_id, action="retry" if retry else "send")
                raise DeliveryHalted("global halt active: outbound delivery blocked")
            state = cur["state"]
            if state in {"UNKNOWN_OUTCOME", "RECONCILING", "SENDING"}:
                self._audit("BLIND_RETRY_REJECTED", delivery_id, state=state)
                raise BlindRetryRejected("outcome unknown: reconcile before any retry")
            if state != "STAGED":
                self._audit("BLIND_RETRY_REJECTED", delivery_id, state=state, reason="already settled")
                raise BlindRetryRejected("delivery is not staged for sending")
            if retry and not cur["retry_allowed"]:
                self._audit("BLIND_RETRY_REJECTED", delivery_id, state=state, reason="no NOT_FOUND reconciliation")
                raise BlindRetryRejected("retry requires a reconciliation that returned NOT_FOUND")
            if not retry and cur["attempts"] > 0:
                self._audit("BLIND_RETRY_REJECTED", delivery_id, state=state, reason="use retry after NOT_FOUND")
                raise BlindRetryRejected("a previous attempt exists: use retry after reconciliation")
            envelope = self._envelope(cur)
            prev_attempts = cur["attempts"]
            prev_retry_allowed = cur["retry_allowed"]
            attempts = prev_attempts + 1
            self._set(delivery_id, "SENDING", attempts=attempts, retry_allowed=False)
            self._audit("SEND", delivery_id, attempt=attempts, idempotency_key=cur["idempotency_key"])
            self._crash("after_sending")
            from .halt import HaltedError, outbound_barrier
            action_name = "retry" if retry else "send"
            try:
                with outbound_barrier(local_dir=self.dir, halt_file=self.halt_file,
                                      action=action_name, target=delivery_id) as lease:
                    try:
                        response = transport.send(envelope)
                    except Exception as exc:  # timeout or disconnect after the send may have happened
                        self._set(delivery_id, "UNKNOWN_OUTCOME")
                        self._audit("TIMEOUT", delivery_id, attempt=attempts, error=exc.__class__.__name__)
                        response = None
                        timeout_result = {"state": "UNKNOWN_OUTCOME", "delivery_id": delivery_id}
                    else:
                        timeout_result = None
            except HaltedError:
                self._set(delivery_id, "STAGED", attempts=prev_attempts, retry_allowed=prev_retry_allowed)
                self._audit("BLOCKED_BY_HALT", delivery_id, action=action_name, phase="pre_transport_barrier")
                raise DeliveryHalted("global halt active: outbound delivery blocked") from None
            if lease.halted_during_call:
                self._audit("IN_FLIGHT_AT_HALT", delivery_id, attempt=attempts, action=action_name,
                            outcome="TIMEOUT" if timeout_result is not None else "COMPLETED")
            if timeout_result is not None:
                return timeout_result
            self._crash("after_transport")
            return self._apply_send_response(delivery_id, response)
        finally:
            self._unlock(fd)

    def _check_correlation(self, cur, answer, *, require_key=False, require_payload=False):
        if not isinstance(answer, dict):
            raise DeliveryError("response must be an object")
        if require_key:
            if answer.get("idempotency_key") != cur["idempotency_key"]:
                raise DeliveryError("response idempotency_key missing or mismatched")
        elif "idempotency_key" in answer and answer.get("idempotency_key") != cur["idempotency_key"]:
            raise DeliveryError("response idempotency_key mismatch")
        if require_payload:
            if answer.get("delivery_id") != cur["delivery_id"] or answer.get("payload_hash") != cur["payload_hash"]:
                raise Conflict("response payload or delivery_id mismatch")
        else:
            if "delivery_id" in answer and answer.get("delivery_id") != cur["delivery_id"]:
                raise DeliveryError("response delivery_id mismatch")
            if "payload_hash" in answer and answer.get("payload_hash") != cur["payload_hash"]:
                raise DeliveryError("response payload_hash mismatch")
            if "payload_sha256" in answer and answer.get("payload_sha256") != cur["payload_hash"]:
                raise DeliveryError("response payload_sha256 mismatch")
        if "attempt" in answer and (type(answer["attempt"]) is not int or answer["attempt"] != cur["attempts"]):
            raise DeliveryError("response attempt does not match current attempt")
        if "recipient" in answer and answer.get("recipient") != cur["recipient"]:
            raise DeliveryError("response recipient mismatch")
        if "scope" in answer and answer.get("scope") != cur["scope"]:
            raise DeliveryError("response scope mismatch")

    @staticmethod
    def _has_conflict_field(obj):
        if not isinstance(obj, dict):
            return False
        if obj.get("conflict") is not None:
            return True
        if obj.get("conflicts"):
            return True
        return False

    def _check_not_found_evidence(self, cur, answer):
        if self._has_conflict_field(answer):
            raise Conflict("NOT_FOUND response carries conflict")
        for forbidden in ("ack", "result", "remote_id"):
            if answer.get(forbidden) is not None:
                raise Conflict("NOT_FOUND response carries contradictory " + forbidden)
        if answer.get("received") is True:
            raise Conflict("NOT_FOUND response contradicts received=True")
        if answer.get("remote_status") not in (None, "NOT_FOUND"):
            raise Conflict("NOT_FOUND response contradicts remote_status")
        self._check_correlation(cur, answer, require_key=True)
        digest = sha256(canonical(answer))
        ids = {k: str(answer[k]) for k in ("receipt_id", "evidence_id", "reconcile_id", "nonce", "token")
               if answer.get(k) is not None}
        consumed = list(cur.get("consumed_not_found") or [])
        for prev in consumed:
            if not isinstance(prev, dict):
                continue
            if prev.get("digest") == digest:
                raise DeliveryError("replayed NOT_FOUND receipt already consumed")
            prev_ids = prev.get("ids") or {}
            for k, v in ids.items():
                if prev_ids.get(k) == v:
                    raise DeliveryError("replayed NOT_FOUND evidence id already consumed: " + k)
            if isinstance(prev.get("attempt"), int) and prev["attempt"] >= cur["attempts"]:
                raise DeliveryError("NOT_FOUND receipt already consumed for current attempt")
        return {"attempt": cur["attempts"], "digest": digest, "ids": ids}

    def _apply_receipt(self, cur, *, outer_status, ack, source, require_ack=False, remote=None, conflict=None):
        """Unified validation and transition for sync send, async ACK, and reconcile."""
        delivery_id = cur["delivery_id"]
        if cur["state"] in TERMINAL:
            self._audit("ACK_REJECTED", delivery_id, source=source, state=cur["state"], reason="terminal state immutable")
            raise DeliveryError("terminal state cannot be overwritten: " + cur["state"])
        checked = None
        if ack is not None or require_ack:
            checked = self._check_ack(cur, ack)
        if outer_status in {"ACKED", "RECEIVED"}:
            if conflict is not None or self._has_conflict_field(ack):
                self._audit("CONFLICT", delivery_id, source=source,
                            reason=f"outer {outer_status} contradicts conflict evidence")
                self._audit("ACK_REJECTED", delivery_id, source=source, reason="ACKED response carries conflict")
                self._set(delivery_id, "UNKNOWN_OUTCOME", retry_allowed=False)
                out = {"state": "UNKNOWN_OUTCOME", "delivery_id": delivery_id}
                if remote is not None:
                    out["remote"] = "UNCONFIRMED"
                return out
            if checked is not None and checked["status"] != "ACKED":
                self._audit("CONFLICT", delivery_id, source=source,
                            reason=f"outer {outer_status} contradicts inner {checked['status']}")
                self._audit("ACK_REJECTED", delivery_id, source=source, reason="contradictory inner ACK status")
                self._set(delivery_id, "UNKNOWN_OUTCOME", retry_allowed=False)
                out = {"state": "UNKNOWN_OUTCOME", "delivery_id": delivery_id}
                if remote is not None:
                    out["remote"] = "UNCONFIRMED"
                return out
            self._set(delivery_id, "ACKED", ack=checked, retry_allowed=False)
            if source == "reconcile":
                self._audit("RECONCILED", delivery_id, remote=remote)
                return {"state": "ACKED", "remote": remote, "delivery_id": delivery_id}
            self._audit("ACK", delivery_id, source=source)
            return {"state": "ACKED", "delivery_id": delivery_id}
        if outer_status == "REJECTED":
            if checked is not None and checked["status"] != "REJECTED":
                self._audit("CONFLICT", delivery_id, source=source,
                            reason=f"outer REJECTED contradicts inner {checked['status']}")
                self._audit("ACK_REJECTED", delivery_id, source=source, reason="contradictory inner ACK status")
                self._set(delivery_id, "UNKNOWN_OUTCOME", retry_allowed=False)
                out = {"state": "UNKNOWN_OUTCOME", "delivery_id": delivery_id}
                if remote is not None:
                    out["remote"] = "UNCONFIRMED"
                return out
            self._set(delivery_id, "FAILED", ack=checked, result={"status": "REJECTED"}, retry_allowed=False)
            self._audit("FAILED", delivery_id, source=source, reason="receiver rejected")
            out = {"state": "FAILED", "delivery_id": delivery_id}
            if remote is not None:
                out["remote"] = remote
            return out
        raise DeliveryError("unsupported outer receipt status")

    def _apply_send_response(self, delivery_id, response):
        cur = self._load(delivery_id)
        if not isinstance(response, dict) or response.get("status") not in {"ACKED", "REJECTED"}:
            self._set(delivery_id, "UNKNOWN_OUTCOME", retry_allowed=False)
            self._audit("UNKNOWN_OUTCOME", delivery_id, reason="unrecognized transport response")
            return {"state": "UNKNOWN_OUTCOME", "delivery_id": delivery_id}
        outer = response["status"]
        try:
            self._check_correlation(cur, response)
            conflict_val = response.get("conflict") if self._has_conflict_field(response) else None
            if conflict_val is None and self._has_conflict_field(response):
                conflict_val = response.get("conflicts")
            return self._apply_receipt(cur, outer_status=outer, ack=response.get("ack"), source="send",
                                       require_ack=(outer == "ACKED"), conflict=conflict_val)
        except DeliveryError as exc:
            self._set(delivery_id, "UNKNOWN_OUTCOME", retry_allowed=False)
            self._audit("ACK_REJECTED", delivery_id, source="send", reason=str(exc))
            return {"state": "UNKNOWN_OUTCOME", "delivery_id": delivery_id}

    def _check_binding(self, cur, receipt):
        if not isinstance(receipt, dict):
            raise DeliveryError("receipt must be an object")
        for key in ("delivery_id", "idempotency_key", "payload_hash"):
            if receipt.get(key) != cur[key]:
                raise DeliveryError("receipt binding mismatch: " + key)
        if receipt.get("recipient") != cur["recipient"] or receipt.get("scope") != cur["scope"]:
            raise DeliveryError("receipt scope mismatch")

    def _check_ack(self, cur, ack):
        self._check_binding(cur, ack)
        if self._has_conflict_field(ack):
            raise Conflict("ACK carries conflict")
        if ack.get("kind") != "ACK" or ack.get("status") not in ACK_STATUSES:
            raise DeliveryError("invalid ACK")
        return {k: ack[k] for k in ("kind", "status", "delivery_id", "idempotency_key", "payload_hash",
                                    "recipient", "scope")}

    def reconcile(self, delivery_id, receiver, *, actor):
        fd = self._lock()
        try:
            cur = self._load(delivery_id)
            self._authorize(cur, actor, "reconcile")
            if cur["state"] != "UNKNOWN_OUTCOME":
                self._audit("RECONCILE_REJECTED", delivery_id, state=cur["state"])
                raise DeliveryError("reconcile applies only to UNKNOWN_OUTCOME")
            self._set(delivery_id, "RECONCILING", retry_allowed=False)
            self._audit("RECONCILE_START", delivery_id, idempotency_key=cur["idempotency_key"])
            self._crash("during_reconcile")
            try:
                answer = receiver.reconcile(cur["idempotency_key"])
            except Exception as exc:
                self._set(delivery_id, "UNKNOWN_OUTCOME", retry_allowed=False)
                self._audit("RECONCILE_UNCONFIRMED", delivery_id, error=exc.__class__.__name__)
                return {"state": "UNKNOWN_OUTCOME", "remote": "UNCONFIRMED", "delivery_id": delivery_id}
            status = answer.get("status") if isinstance(answer, dict) else None
            if status in REMOTE_FOUND or status == "REJECTED":
                try:
                    self._check_correlation(cur, answer, require_payload=True)
                except Conflict:
                    self._set(delivery_id, "DEAD_LETTER", retry_allowed=False)
                    self._audit("CONFLICT", delivery_id, reason="receiver holds a different payload for this key")
                    return {"state": "DEAD_LETTER", "remote": status, "delivery_id": delivery_id}
                except DeliveryError as exc:
                    self._set(delivery_id, "UNKNOWN_OUTCOME", retry_allowed=False)
                    self._audit("RECONCILE_UNCONFIRMED", delivery_id, reason=str(exc))
                    return {"state": "UNKNOWN_OUTCOME", "remote": "UNCONFIRMED", "delivery_id": delivery_id}
                if status in REMOTE_FOUND and answer.get("conflict"):
                    self._set(delivery_id, "UNKNOWN_OUTCOME", retry_allowed=False)
                    self._audit("CONFLICT", delivery_id, source="reconcile",
                                reason=f"outer {status} contradicts conflict {answer.get('conflict')}")
                    return {"state": "UNKNOWN_OUTCOME", "remote": "UNCONFIRMED", "delivery_id": delivery_id}
                try:
                    return self._apply_receipt(cur, outer_status=status, ack=answer.get("ack"),
                                               source="reconcile", require_ack=False, remote=status)
                except DeliveryError as exc:
                    self._set(delivery_id, "UNKNOWN_OUTCOME", retry_allowed=False)
                    self._audit("ACK_REJECTED", delivery_id, source="reconcile", reason=str(exc))
                    return {"state": "UNKNOWN_OUTCOME", "remote": "UNCONFIRMED", "delivery_id": delivery_id}
            if status == "NOT_FOUND":
                try:
                    evidence_entry = self._check_not_found_evidence(cur, answer)
                except DeliveryError as exc:
                    self._set(delivery_id, "UNKNOWN_OUTCOME", retry_allowed=False)
                    self._audit("CONFLICT", delivery_id, source="reconcile", reason=str(exc))
                    self._audit("RECONCILE_UNCONFIRMED", delivery_id, reason=str(exc))
                    return {"state": "UNKNOWN_OUTCOME", "remote": "UNCONFIRMED", "delivery_id": delivery_id}
                consumed = list(cur.get("consumed_not_found") or []) + [evidence_entry]
                if cur["attempts"] >= self.max_attempts:
                    self._set(delivery_id, "DEAD_LETTER", retry_allowed=False, consumed_not_found=consumed)
                    self._audit("DEAD_LETTER", delivery_id, reason="attempt limit reached")
                    return {"state": "DEAD_LETTER", "remote": status, "delivery_id": delivery_id}
                self._set(delivery_id, "STAGED", retry_allowed=True, consumed_not_found=consumed)
                self._audit("RECONCILED", delivery_id, remote="NOT_FOUND", attempt=cur["attempts"])
                return {"state": "STAGED", "remote": "NOT_FOUND", "delivery_id": delivery_id}
            self._set(delivery_id, "UNKNOWN_OUTCOME", retry_allowed=False)
            self._audit("RECONCILE_UNCONFIRMED", delivery_id, remote=str(status))
            return {"state": "UNKNOWN_OUTCOME", "remote": "UNCONFIRMED", "delivery_id": delivery_id}
        finally:
            self._unlock(fd)

    def record_ack(self, delivery_id, ack, *, actor):
        fd = self._lock()
        try:
            cur = self._load(delivery_id)
            self._authorize_receipt(cur, actor, "ack")
            if cur["state"] in TERMINAL:
                self._audit("ACK_REJECTED", delivery_id, state=cur["state"], reason="terminal state immutable")
                raise DeliveryError("ACK not expected in terminal state " + cur["state"])
            if cur["state"] not in {"SENDING", "UNKNOWN_OUTCOME", "RECONCILING", "ACKED"}:
                self._audit("ACK_REJECTED", delivery_id, state=cur["state"])
                raise DeliveryError("ACK not expected in state " + cur["state"])
            try:
                checked = self._check_ack(cur, ack)
            except Conflict as exc:
                self._audit("CONFLICT", delivery_id, source="receipt", reason=str(exc))
                self._audit("ACK_REJECTED", delivery_id, reason=str(exc))
                if cur["state"] != "ACKED":
                    self._set(delivery_id, "UNKNOWN_OUTCOME", retry_allowed=False)
                raise
            except DeliveryError as exc:
                self._audit("ACK_REJECTED", delivery_id, reason=str(exc))
                raise
            if cur["state"] == "ACKED":
                if cur["ack"] is not None:
                    if checked == cur["ack"]:
                        self._audit("DUPLICATE", delivery_id, action="ack")
                        return {"state": "ACKED", "delivery_id": delivery_id}
                    self._audit("CONFLICT", delivery_id, source="receipt", reason="conflicting ACK for ACKED delivery")
                    self._audit("ACK_REJECTED", delivery_id, reason="conflicting ACK")
                    raise DeliveryError("conflicting ACK for already ACKED delivery")
                if checked["status"] != "ACKED":
                    self._audit("CONFLICT", delivery_id, source="receipt",
                                reason="rejected ACK conflicts with ACKED delivery")
                    self._audit("ACK_REJECTED", delivery_id, reason="conflicting ACK")
                    raise DeliveryError("conflicting ACK for already ACKED delivery")
            return self._apply_receipt(cur, outer_status=checked["status"], ack=checked, source="receipt")
        finally:
            self._unlock(fd)

    def _authorize_receipt(self, cur, actor, action):
        # The receipt actor is the recipient side; it must be allowed for this role and scope.
        try:
            self.policy.check(actor, cur["sender"], cur["role"], cur["scope"], action)
            if actor != cur["recipient"]:
                raise Denied("only the recorded recipient may submit receipts")
        except Denied as exc:
            self._audit("DENIED", cur["delivery_id"], action=action, reason=str(exc))
            raise

    def record_result(self, delivery_id, result, *, actor):
        fd = self._lock()
        try:
            cur = self._load(delivery_id)
            self._authorize_receipt(cur, actor, "result")
            if cur["state"] != "ACKED":
                self._audit("RESULT_REJECTED", delivery_id, state=cur["state"])
                raise DeliveryError("RESULT requires ACKED")
            try:
                self._check_binding(cur, result)
                if result.get("kind") != "RESULT" or result.get("status") not in RESULT_STATUSES:
                    raise DeliveryError("invalid RESULT")
            except DeliveryError as exc:
                self._audit("RESULT_REJECTED", delivery_id, reason=str(exc))
                raise
            stored = {k: result[k] for k in ("kind", "status", "delivery_id", "idempotency_key", "payload_hash",
                                             "recipient", "scope")}
            state = "RESULT_RECEIVED" if stored["status"] == "DONE" else "FAILED"
            self._set(delivery_id, state, result=stored)
            self._audit("RESULT", delivery_id, status=stored["status"])
            return {"state": state, "delivery_id": delivery_id}
        finally:
            self._unlock(fd)

    def recover(self):
        """Scan persisted state after a restart. In-flight sends become UNKNOWN_OUTCOME."""
        fd = self._lock()
        try:
            self.wal.recover()
            self.audit_log.recover()
            changed = []
            for delivery_id, cur in sorted(self._deliveries().items()):
                if cur["state"] == "SENDING":
                    self._set(delivery_id, "UNKNOWN_OUTCOME")
                    self._audit("RECOVERY", delivery_id, previous="SENDING", state="UNKNOWN_OUTCOME")
                    changed.append(delivery_id)
                elif cur["state"] == "RECONCILING":
                    self._set(delivery_id, "UNKNOWN_OUTCOME")
                    self._audit("RECOVERY", delivery_id, previous="RECONCILING", state="UNKNOWN_OUTCOME")
                    changed.append(delivery_id)
            self._audit("RECOVERY_SCAN", None, changed=changed)
            return changed
        finally:
            self._unlock(fd)
