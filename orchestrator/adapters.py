"""Endpoint adapters, offline resume, conflict isolation and least privilege.

Standard library only. Adapters talk to a caller-supplied simulated hub. Nothing here
opens a network connection or changes a live transport, publication or billing switch.
Outbound items are delivered through the P9 delivery engine, so an item whose outcome is
unknown is reconciled before any retry. Conflicting writes are quarantined and never
overwrite the stored resource.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
from dataclasses import dataclass
from enum import Enum

from .delivery import AppendLog, DeliveryEngine, Policy, atomic_write, canonical, sha256
from .halt import is_halted

NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}")
SEGMENT = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}")
READ_ACTIONS = {"read"}
WRITE_ACTIONS = {"write"}


class AdapterError(Exception):
    pass


class Denied(AdapterError):
    """Least-privilege check failed. Fail closed."""


class AdapterHalted(AdapterError):
    """Endpoint sync blocked because global halt is active."""


class EndpointType(str, Enum):
    DESKTOP = "DESKTOP"
    LAPTOP = "LAPTOP"
    EXECUTOR = "EXECUTOR"


@dataclass(frozen=True)
class AdapterCapability:
    name: str
    read_only: bool = True


@dataclass(frozen=True)
class EndpointProfile:
    endpoint_id: str
    endpoint_type: EndpointType
    capabilities: tuple
    scopes: tuple
    actions: tuple
    resource_prefixes: tuple
    max_payload_bytes: int
    allow_attachments: bool = False
    role: str = "endpoint"
    hub_recipient: str = "hub"

    def __post_init__(self):
        if not isinstance(self.endpoint_id, str) or not NAME.fullmatch(self.endpoint_id):
            raise Denied("invalid endpoint id")
        if not isinstance(self.endpoint_type, EndpointType):
            raise Denied("endpoint type must be DESKTOP, LAPTOP or EXECUTOR")
        if type(self.max_payload_bytes) is not int or self.max_payload_bytes <= 0:
            raise Denied("max payload must be a positive integer")
        if type(self.allow_attachments) is not bool:
            raise Denied("attachment permission must be boolean")
        for prefix in self.resource_prefixes:
            check_resource_path(prefix[:-1] if isinstance(prefix, str) and prefix.endswith("/") else prefix)


def check_resource_path(resource):
    """Reject absolute paths, traversal, empty segments and unusual characters."""
    if not isinstance(resource, str) or not resource or len(resource) > 512:
        raise Denied("invalid resource path")
    if resource.startswith(("/", "\\")) or "\\" in resource or "\x00" in resource or ":" in resource:
        raise Denied("resource path outside allowed roots")
    parts = resource.split("/")
    if any(part in {"", ".", ".."} or not SEGMENT.fullmatch(part) for part in parts):
        raise Denied("resource path traversal rejected")
    return resource


def _under_prefix(resource, prefix):
    if prefix.endswith("/"):
        return resource.startswith(prefix)
    return resource == prefix or resource.startswith(prefix + "/")


class SimulatedHub:
    """In-memory hub with revisions, idempotency keys and optional faults."""

    def __init__(self):
        self.online = True
        self.resources = {}
        self.keys = {}
        self.applied = []
        self.fault = None  # None | "drop_before_apply" | "drop_after_apply"
        self.send_calls = 0

    def snapshot(self, resource):
        cur = self.resources.get(resource)
        if cur is None:
            return {"revision": 0, "etag": None, "payload": None}
        return {"revision": cur["revision"], "etag": cur["etag"], "payload": cur["payload"]}

    def send(self, envelope):
        self.send_calls += 1
        if not self.online:
            raise ConnectionError("simulated offline")
        if self.fault == "drop_before_apply":
            raise TimeoutError("simulated disconnect before apply")
        command = json.loads(envelope["text"].decode("utf-8"))
        key = envelope["idempotency_key"]
        prior = self.keys.get(key)
        if prior is not None:
            if prior["payload_hash"] != envelope["payload_hash"] or prior["delivery_id"] != envelope["delivery_id"]:
                return {"status": "REJECTED", "reason": "CONFLICT_KEY"}
            return json.loads(json.dumps(prior["response"]))
        resource = command["resource"]
        current = self.resources.get(resource, {"revision": 0, "etag": None})
        expected = command["expected_revision"]
        if expected != current["revision"]:
            reason = "VERSION_FORK" if expected < current["revision"] else "OUT_OF_ORDER"
            response = {"status": "REJECTED", "reason": reason}
            self.keys[key] = {"payload_hash": envelope["payload_hash"], "delivery_id": envelope["delivery_id"],
                              "conflict": reason, "response": response}
            return dict(response)
        if command.get("expected_etag") is not None and command.get("expected_etag") != current["etag"]:
            response = {"status": "REJECTED", "reason": "ETAG_MISMATCH"}
            self.keys[key] = {"payload_hash": envelope["payload_hash"], "delivery_id": envelope["delivery_id"],
                              "conflict": "ETAG_MISMATCH", "response": response}
            return dict(response)
        payload = command["payload"]
        revision = current["revision"] + 1
        etag = sha256(canonical({"resource": resource, "revision": revision, "payload": payload}))
        self.resources[resource] = {"revision": revision, "etag": etag, "payload": payload,
                                    "endpoint_id": command["endpoint_id"]}
        response = self._ack(envelope)
        self.keys[key] = {"payload_hash": envelope["payload_hash"], "delivery_id": envelope["delivery_id"],
                          "conflict": None, "revision": revision, "response": response}
        self.applied.append(key)
        if self.fault == "drop_after_apply":
            raise TimeoutError("simulated disconnect after apply")
        return json.loads(json.dumps(response))

    def _ack(self, envelope):
        return {"status": "ACKED", "ack": {
            "kind": "ACK", "status": "ACKED", "delivery_id": envelope["delivery_id"],
            "idempotency_key": envelope["idempotency_key"], "payload_hash": envelope["payload_hash"],
            "recipient": envelope["recipient"], "scope": envelope["scope"]}}

    def reconcile(self, key):
        if not self.online:
            raise ConnectionError("simulated offline")
        item = self.keys.get(key)
        if item is None:
            return {"status": "NOT_FOUND", "idempotency_key": key}
        if item.get("conflict"):
            return {"status": "REJECTED", "idempotency_key": key, "delivery_id": item["delivery_id"],
                    "payload_hash": item["payload_hash"], "conflict": item["conflict"], "reason": item["conflict"]}
        return {"status": "ACKED", "idempotency_key": key, "delivery_id": item["delivery_id"],
                "payload_hash": item["payload_hash"], "ack": json.loads(json.dumps(item["response"]["ack"]))}

    def conflict_for(self, key):
        item = self.keys.get(key)
        return item.get("conflict") if item else None


class SimulatedEndpointAdapter:
    def __init__(self, directory, profile, hub, *, crash_at=None, halt_file=None):
        if not isinstance(profile, EndpointProfile):
            raise Denied("endpoint profile required")
        self.dir = directory
        os.makedirs(directory, exist_ok=True)
        self.profile = profile
        self.hub = hub
        self.crash_at = crash_at
        self.online = True
        self.state_path = os.path.join(directory, "endpoint.json")
        self.audit_log = AppendLog(os.path.join(directory, "audit.jsonl"))
        self.quarantine_log = AppendLog(os.path.join(directory, "quarantine.jsonl"))
        policy = Policy({
            profile.endpoint_id: {"roles": [profile.role], "recipients": [profile.hub_recipient],
                                  "scopes": list(profile.scopes),
                                  "actions": ["stage", "send", "retry", "reconcile"]},
        })
        self.halt_file = halt_file
        self.engine = DeliveryEngine(os.path.join(directory, "delivery"), policy, crash_at=None, halt_file=halt_file)
        if not os.path.exists(self.state_path):
            self._save({"outbox_cursor": 0, "inbox_cursor": 0, "next_seq": 1, "items": [], "inbox": {}})

    # --- persistence
    def _load(self):
        with open(self.state_path, "rb") as fh:
            state = json.loads(fh.read())
        if not isinstance(state, dict) or not isinstance(state.get("items"), list):
            raise AdapterError("endpoint state corrupt")
        return state

    def _save(self, state):
        atomic_write(self.state_path, canonical(state))

    def _audit(self, event, **detail):
        safe = {k: v for k, v in detail.items() if k not in {"token", "secret", "password", "credential"}}
        self.audit_log.append("AUDIT", {"event": event, "endpoint_id": self.profile.endpoint_id, "detail": safe})

    def audit(self):
        return [r["data"] for r in self.audit_log.records()]

    def quarantine(self):
        return [r["data"] for r in self.quarantine_log.records()]

    def checkpoint(self):
        state = self._load()
        return {"outbox_cursor": state["outbox_cursor"], "inbox_cursor": state["inbox_cursor"]}

    def _crash(self, point):
        if self.crash_at == point:
            raise RuntimeError("simulated crash at " + point)

    # --- presence
    def set_online(self, online):
        if type(online) is not bool:
            raise AdapterError("online flag must be boolean")
        self.online = online
        self._audit("HEARTBEAT", online=online)

    def heartbeat(self):
        return {"endpoint_id": self.profile.endpoint_id, "type": self.profile.endpoint_type.value,
                "online": self.online and self.hub.online,
                "capabilities": [c.name for c in self.profile.capabilities]}

    # --- authorization
    def authorize(self, *, endpoint_id, scope, action, resource, payload=b"", attachments=None):
        try:
            if endpoint_id != self.profile.endpoint_id:
                raise Denied("cross-endpoint access rejected")
            if not isinstance(scope, str) or scope not in self.profile.scopes:
                raise Denied("scope not granted")
            if not isinstance(action, str) or action not in self.profile.actions:
                raise Denied("action not granted")
            check_resource_path(resource)
            if not any(_under_prefix(resource, p) for p in self.profile.resource_prefixes):
                raise Denied("resource outside granted prefixes")
            if action in WRITE_ACTIONS:
                caps = [c for c in self.profile.capabilities if c.name == "write"]
                if not caps or any(c.read_only for c in caps):
                    raise Denied("endpoint is read-only")
            elif action not in READ_ACTIONS:
                raise Denied("unknown action")
            data = payload if isinstance(payload, bytes) else None
            if data is None:
                raise Denied("payload must be bytes")
            size = len(data)
            for att in attachments or []:
                if not self.profile.allow_attachments:
                    raise Denied("attachments not granted")
                if not isinstance(att, dict) or not isinstance(att.get("data"), bytes):
                    raise Denied("invalid attachment")
                size += len(att["data"])
            if size > self.profile.max_payload_bytes:
                raise Denied("payload exceeds limit")
        except Denied as exc:
            self._audit("DENIED", action=str(action), reason=str(exc))
            raise
        return True

    def read(self, resource, *, scope, endpoint_id=None):
        self.authorize(endpoint_id=endpoint_id or self.profile.endpoint_id, scope=scope, action="read",
                       resource=resource)
        self._audit("READ", resource=resource)
        return self.hub.snapshot(resource)

    def grant(self, **changes):
        """Endpoints cannot widen their own permissions."""
        self._audit("DENIED", action="grant", reason="privilege escalation rejected")
        raise Denied("privilege escalation rejected")

    # --- outbox
    def enqueue(self, *, idempotency_key, scope, resource, payload, expected_revision, expected_etag=None,
                attachments=None, endpoint_id=None):
        endpoint_id = endpoint_id or self.profile.endpoint_id
        self.authorize(endpoint_id=endpoint_id, scope=scope, action="write", resource=resource,
                       payload=payload, attachments=attachments)
        if not isinstance(idempotency_key, str) or not NAME.fullmatch(idempotency_key):
            raise AdapterError("invalid idempotency key")
        if type(expected_revision) is not int or expected_revision < 0:
            raise AdapterError("expected revision must be a non-negative integer")
        atts = [{"name": a["name"], "sha256": sha256(a["data"]), "size": len(a["data"])} for a in attachments or []]
        payload_hash = sha256(canonical({"resource": resource, "payload": payload.hex(),
                                         "attachments": atts, "scope": scope,
                                         "expected_revision": expected_revision, "expected_etag": expected_etag}))
        state = self._load()
        for item in state["items"]:
            if item["idempotency_key"] == idempotency_key:
                if item["payload_hash"] == payload_hash:
                    self._audit("DUPLICATE", idempotency_key=idempotency_key)
                    return {"status": "DUPLICATE", "seq": item["seq"]}
                self._quarantine(state, item_like={
                    "seq": None, "idempotency_key": idempotency_key, "resource": resource,
                    "payload_hash": payload_hash}, reason="SAME_KEY_DIFFERENT_PAYLOAD")
                self._save(state)
                return {"status": "QUARANTINED", "reason": "SAME_KEY_DIFFERENT_PAYLOAD"}
        seq = state["next_seq"]
        state["next_seq"] = seq + 1
        state["items"].append({
            "seq": seq, "idempotency_key": idempotency_key, "delivery_id": f"{self.profile.endpoint_id}-{seq}",
            "scope": scope, "resource": resource, "payload": payload.hex(), "attachments": atts,
            "expected_revision": expected_revision, "expected_etag": expected_etag,
            "payload_hash": payload_hash, "status": "QUEUED",
        })
        self._save(state)
        self._audit("QUEUED", seq=seq, idempotency_key=idempotency_key, payload_hash=payload_hash,
                    online=self.online)
        return {"status": "QUEUED", "seq": seq}

    def _quarantine(self, state, *, item_like, reason):
        record = {"seq": item_like.get("seq"), "idempotency_key": item_like.get("idempotency_key"),
                  "resource": item_like.get("resource"), "payload_hash": item_like.get("payload_hash"),
                  "reason": reason, "endpoint_id": self.profile.endpoint_id}
        self.quarantine_log.append("QUARANTINE", record)
        self._audit("QUARANTINED", seq=record["seq"], idempotency_key=record["idempotency_key"], reason=reason)

    def _command_text(self, item):
        return canonical({
            "endpoint_id": self.profile.endpoint_id, "resource": item["resource"],
            "payload": item["payload"], "expected_revision": item["expected_revision"],
            "expected_etag": item["expected_etag"], "attachments": item["attachments"],
        }).decode()

    def _stage(self, item):
        if self.engine.status(item["delivery_id"]) is None:
            self.engine.stage(delivery_id=item["delivery_id"], idempotency_key=item["idempotency_key"],
                              sender=self.profile.endpoint_id, recipient=self.profile.hub_recipient,
                              role=self.profile.role, scope=item["scope"], text=self._command_text(item))

    def sync(self):
        """Resume queued items in sequence order. Unknown outcomes are reconciled first."""
        if is_halted(local_dir=self.dir, halt_file=self.halt_file):
            self._audit("BLOCKED_BY_HALT", action="sync")
            raise AdapterHalted("global halt active: endpoint sync blocked")
        state = self._load()
        if not (self.online and self.hub.online):
            self._audit("SYNC_DEFERRED", reason="offline", cursor=state["outbox_cursor"])
            return {"status": "OFFLINE", "cursor": state["outbox_cursor"], "processed": []}
        processed = []
        items = sorted(state["items"], key=lambda i: i["seq"])
        for item in items:
            if item["seq"] <= state["outbox_cursor"] or item["status"] in {"ACKED", "QUARANTINED"}:
                continue
            if is_halted(local_dir=self.dir, halt_file=self.halt_file):
                self._audit("BLOCKED_BY_HALT", action="sync", seq=item["seq"])
                raise AdapterHalted("global halt active: endpoint sync blocked")
            if item["seq"] != state["outbox_cursor"] + 1 and item["status"] == "QUEUED":
                # Earlier sequence numbers must be settled first; quarantined or acked ones are settled.
                earlier = [i for i in items if state["outbox_cursor"] < i["seq"] < item["seq"]
                           and i["status"] not in {"ACKED", "QUARANTINED"}]
                if earlier:
                    break
            outcome = self._sync_item(item)
            processed.append({"seq": item["seq"], "status": outcome})
            if outcome == "UNKNOWN_OUTCOME":
                break
            if outcome in {"ACKED", "QUARANTINED", "FAILED"}:
                item["status"] = "QUARANTINED" if outcome != "ACKED" else "ACKED"
                while True:
                    nxt = state["outbox_cursor"] + 1
                    match = [i for i in items if i["seq"] == nxt]
                    if not match or match[0]["status"] not in {"ACKED", "QUARANTINED"}:
                        break
                    state["outbox_cursor"] = nxt
                self._save(state)
                self._crash("after_item")
            else:
                item["status"] = outcome
                self._save(state)
                break
        self._save(state)
        return {"status": "SYNCED", "cursor": state["outbox_cursor"], "processed": processed}

    def _sync_item(self, item):
        self._stage(item)
        engine_state = self.engine.status(item["delivery_id"])
        if engine_state == "SENDING":
            self.engine.recover()
            engine_state = self.engine.status(item["delivery_id"])
        if engine_state == "UNKNOWN_OUTCOME":
            answer = self.engine.reconcile(item["delivery_id"], self.hub, actor=self.profile.endpoint_id)
            self._audit("RECONCILED", seq=item["seq"], remote=answer.get("remote"), state=answer["state"])
            if answer["state"] == "UNKNOWN_OUTCOME":
                return "UNKNOWN_OUTCOME"
            if answer["state"] == "DEAD_LETTER":
                self._quarantine(None, item_like=item, reason="REMOTE_CONFLICT")
                return "QUARANTINED"
            if answer["state"] == "ACKED":
                return self._settle_remote(item)
            engine_state = answer["state"]
            if engine_state == "STAGED":
                result = self.engine.retry(item["delivery_id"], self.hub, actor=self.profile.endpoint_id)
                return self._after_send(item, result)
        if engine_state == "STAGED":
            record = self.engine.record(item["delivery_id"])
            if record["attempts"] > 0:
                result = self.engine.retry(item["delivery_id"], self.hub, actor=self.profile.endpoint_id)
            else:
                result = self.engine.send(item["delivery_id"], self.hub, actor=self.profile.endpoint_id)
            return self._after_send(item, result)
        if engine_state == "ACKED":
            return self._settle_remote(item)
        if engine_state in {"FAILED", "DEAD_LETTER"}:
            return self._settle_remote(item, failed=True)
        return "UNKNOWN_OUTCOME"

    def _after_send(self, item, result):
        state = result["state"]
        self._audit("SEND_RESULT", seq=item["seq"], state=state)
        if state == "UNKNOWN_OUTCOME":
            return "UNKNOWN_OUTCOME"
        if state == "ACKED":
            return "ACKED"
        return self._settle_remote(item, failed=True)

    def _settle_remote(self, item, failed=False):
        conflict = self.hub.conflict_for(item["idempotency_key"])
        if conflict or failed:
            self._quarantine(None, item_like=item, reason=conflict or "REJECTED")
            return "QUARANTINED"
        return "ACKED"

    def apply_inbox(self, records):
        """Apply inbound records in cursor order. Conflicts are quarantined and do not block later records."""
        state = self._load()
        results = []
        for rec in sorted(records, key=lambda r: r["cursor"]):
            if type(rec.get("cursor")) is not int or rec["cursor"] <= state["inbox_cursor"]:
                results.append({"cursor": rec.get("cursor"), "status": "DUPLICATE"})
                continue
            if rec["cursor"] != state["inbox_cursor"] + 1:
                results.append({"cursor": rec["cursor"], "status": "DEFERRED_GAP"})
                break
            try:
                self.authorize(endpoint_id=self.profile.endpoint_id, scope=rec.get("scope"), action="read",
                               resource=rec.get("resource"))
                status = "APPLIED"
            except Denied:
                self._quarantine(state, item_like={"seq": rec["cursor"], "idempotency_key": rec.get("idempotency_key"),
                                                   "resource": rec.get("resource"), "payload_hash": None},
                                 reason="INBOX_DENIED")
                status = "QUARANTINED"
            state["inbox_cursor"] = rec["cursor"]
            state["inbox"][str(rec["cursor"])] = status
            results.append({"cursor": rec["cursor"], "status": status})
            self._save(state)
        return results

    def items(self):
        return json.loads(json.dumps(self._load()["items"]))
