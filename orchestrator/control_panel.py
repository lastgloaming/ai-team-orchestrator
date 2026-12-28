"""Offline control panel for tasks, receipts, anomalies, halt and recovery.

Standard library only. The panel reads local synthetic state and renders JSON, plain
text or a self-contained static HTML page. It opens no network connection, loads no
external resource and does not change any live transport, publication or billing switch.
Halt and resume require an explicitly authorized operator. Resume never resends a
delivery and never clears quarantined conflicts.
"""
from __future__ import annotations

import html
import json
import os
import sqlite3

from .delivery import AppendLog, DeliveryEngine, IntegrityError, atomic_write, canonical
from .halt import atomic_halt, domain_halt_path, list_in_flight, read_halt_state, register_control_domain, write_halt_state
from .intake_view import read_intake_ledger

BANNER = "OFFLINE SIMULATION - live transport, publication and billing switches are closed"
MODES = ("RUNNING", "HALTED")
SEVERITY_ORDER = {"critical": 0, "high": 1, "medium": 2, "low": 3}
TASK_BUCKETS = {
    "pending": {"READY", "PENDING", "QUEUED", "STAGED"},
    "in_progress": {"CLAIMED", "RUNNING", "IN_PROGRESS", "SENDING", "RECONCILING"},
    "blocked": {"BLOCKED", "WAITING_FINAL", "UNKNOWN_OUTCOME", "HALTED"},
    "done": {"DONE", "COMPLETED", "RESULT_RECEIVED", "ACKED", "EXPORTED"},
}
DELIVERY_ANOMALIES = {
    "CONFLICT": ("high", "delivery conflict"),
    "DEAD_LETTER": ("critical", "delivery dead letter"),
    "FAILED": ("high", "delivery failed"),
    "INTEGRITY_REJECTED": ("critical", "integrity check failed"),
    "DENIED": ("medium", "delivery permission denied"),
    "ACK_REJECTED": ("medium", "ACK rejected"),
    "RESULT_REJECTED": ("medium", "RESULT rejected"),
    "BLIND_RETRY_REJECTED": ("low", "blind retry rejected"),
}


class PanelError(Exception):
    pass


class Denied(PanelError):
    """Operator authorization failed. Fail closed."""


def _read_json(path):
    with open(path, "rb") as fh:
        return json.loads(fh.read())


class ControlPanel:
    def __init__(self, directory, *, operators=None, sources=None, halt_file=None):
        self.dir = directory
        os.makedirs(directory, exist_ok=True)
        self.operators = {k: set(v) for k, v in (operators or {}).items()}
        self.sources = dict(sources or {})
        self.state_path = os.path.join(directory, "panel.json")
        self.halt_path = domain_halt_path(directory, halt_file=halt_file)
        self.audit_log = AppendLog(os.path.join(directory, "audit.jsonl"))
        if not os.path.exists(self.state_path):
            initial = {"mode": "RUNNING", "reason": None, "operator": None, "generation": 0}
            write_halt_state(self.state_path, initial)
        register_control_domain(os.path.dirname(self.halt_path), halt_file=self.halt_path)

    # --- halt state
    def halt_state(self):
        try:
            state = read_halt_state(self.state_path)
            shared = read_halt_state(self.halt_path) if os.path.isfile(self.halt_path) else None
        except (ValueError, OSError):
            raise PanelError("panel state corrupt") from None
        if not isinstance(state, dict) or state.get("mode") not in MODES:
            raise PanelError("panel state corrupt")
        if shared is not None and shared.get("generation", -1) > state.get("generation", -1):
            return shared
        return state

    def mode(self):
        return self.halt_state()["mode"]

    def audit(self):
        return [r["data"] for r in self.audit_log.records()]

    def verify_audit(self):
        try:
            records = self.audit_log.records()
        except IntegrityError:
            return False
        return all(r["seq"] == i + 1 for i, r in enumerate(records))

    def _audit(self, event, **detail):
        safe = {k: v for k, v in detail.items() if k not in {"token", "secret", "password", "credential"}}
        self.audit_log.append("AUDIT", dict(safe, event=event))

    def _authorize(self, operator, action):
        allowed = self.operators.get(operator) if isinstance(operator, str) else None
        if not allowed or action not in allowed:
            self._audit("DENIED", action=action, operator=operator if isinstance(operator, str) else None,
                        reason="operator not authorized")
            raise Denied("operator not authorized for " + action)

    def dispatch_allowed(self):
        return self.mode() == "RUNNING"

    def guard_dispatch(self, action="dispatch"):
        """Raise while halted. Callers use this before dispatch, endpoint sync or send."""
        if not self.dispatch_allowed():
            self._audit("BLOCKED_BY_HALT", action=action)
            raise PanelError("halted: " + action + " blocked")
        return True

    def guarded_sync(self, adapter):
        self.guard_dispatch("endpoint_sync")
        return adapter.sync()

    def guarded_send(self, engine, delivery_id, transport, *, actor):
        self.guard_dispatch("send")
        return engine.send(delivery_id, transport, actor=actor)

    def halt(self, *, operator, reason):
        self._authorize(operator, "halt")
        if not isinstance(reason, str) or not reason.strip():
            raise PanelError("halt reason required")
        state = self.halt_state()
        if state["mode"] == "HALTED":
            in_flight = list_in_flight([self.state_path, self.halt_path])
            self._audit("HALT_DUPLICATE", operator=operator, in_flight_count=len(in_flight))
            return {"mode": "HALTED", "changed": False, "in_flight_count": len(in_flight), "in_flight": in_flight}
        state = {"mode": "HALTED", "reason": reason.strip(), "operator": operator,
                 "generation": state["generation"] + 1}
        barrier_info = atomic_halt([self.state_path, self.halt_path], state)
        self._audit("HALT", operator=operator, reason=reason.strip(), generation=state["generation"],
                    in_flight_count=barrier_info["in_flight_count"], in_flight=barrier_info["in_flight"])
        return {
            "mode": "HALTED",
            "changed": True,
            "in_flight_count": barrier_info["in_flight_count"],
            "in_flight": barrier_info["in_flight"],
        }

    # --- sources
    def _delivery_engine(self):
        path = self.sources.get("delivery_dir")
        if not path or not os.path.isdir(path):
            return None
        return DeliveryEngine(path, {})

    def _deliveries(self):
        engine = self._delivery_engine()
        if engine is None:
            return {}
        return engine._deliveries()

    def _tasks(self):
        tasks = []
        db_path = self.sources.get("v1_db")
        if db_path and os.path.isfile(db_path):
            db = sqlite3.connect(f"file:{os.path.abspath(db_path)}?mode=ro", uri=True)
            try:
                for task_id, state in db.execute("SELECT id,state FROM v1_task ORDER BY id"):
                    tasks.append({"id": task_id, "state": state, "source": "v1"})
            finally:
                db.close()
        for item in self.sources.get("tasks", []):
            tasks.append({"id": item["id"], "state": item["state"], "source": item.get("source", "synthetic")})
        return tasks

    def _endpoints(self):
        out = []
        for endpoint_id, path in sorted((self.sources.get("endpoints") or {}).items()):
            state_path = os.path.join(path, "endpoint.json")
            if not os.path.isfile(state_path):
                out.append({"endpoint_id": endpoint_id, "status": "UNAVAILABLE"})
                continue
            state = _read_json(state_path)
            counts = {}
            for item in state.get("items", []):
                counts[item["status"]] = counts.get(item["status"], 0) + 1
            out.append({"endpoint_id": endpoint_id, "status": "OK", "outbox_cursor": state.get("outbox_cursor"),
                        "inbox_cursor": state.get("inbox_cursor"), "items": counts,
                        "queued": counts.get("QUEUED", 0) + counts.get("UNKNOWN_OUTCOME", 0)})
        return out

    def _intake(self):
        intake = self.sources.get("intake")
        if not intake:
            return None
        return read_intake_ledger(intake["directory"], repo=intake["repo"], pr=intake["pr"])

    # --- views
    def tasks_view(self):
        tasks = self._tasks()
        distribution, buckets = {}, {"pending": 0, "in_progress": 0, "blocked": 0, "done": 0, "other": 0}
        for task in tasks:
            distribution[task["state"]] = distribution.get(task["state"], 0) + 1
            bucket = next((b for b, states in TASK_BUCKETS.items() if task["state"] in states), "other")
            buckets[bucket] += 1
        intake = self._intake()
        return {"mode": self.mode(), "total": len(tasks), "states": distribution, "buckets": buckets,
                "tasks": tasks, "intake": None if intake is None else {
                    "status": intake["status"], "staged_comments": len(intake["comments"]),
                    "platform_action": intake["platform_action"], "delivery": intake["delivery"]},
                "endpoints": self._endpoints()}

    def receipts_view(self):
        deliveries = self._deliveries()
        states, rows, pending = {}, [], []
        for delivery_id, cur in sorted(deliveries.items()):
            states[cur["state"]] = states.get(cur["state"], 0) + 1
            row = {"delivery_id": delivery_id, "state": cur["state"], "idempotency_key": cur["idempotency_key"],
                   "payload_hash": cur["payload_hash"], "attempts": cur["attempts"],
                   "ack": None if cur["ack"] is None else cur["ack"].get("status"),
                   "result": None if cur["result"] is None else cur["result"].get("status"),
                   "binding": "BOUND" if cur["ack"] is None or (
                       cur["ack"].get("idempotency_key") == cur["idempotency_key"]
                       and cur["ack"].get("payload_hash") == cur["payload_hash"]) else "MISMATCH"}
            rows.append(row)
            if cur["state"] in {"UNKNOWN_OUTCOME", "RECONCILING", "SENDING"}:
                pending.append(delivery_id)
        return {"states": states, "deliveries": rows, "reconcile_queue": pending,
                "acked": states.get("ACKED", 0), "results": states.get("RESULT_RECEIVED", 0)}

    def _quarantine(self):
        rows = []
        for endpoint_id, path in sorted((self.sources.get("endpoints") or {}).items()):
            log = os.path.join(path, "quarantine.jsonl")
            if os.path.isfile(log):
                for rec in AppendLog(log).records():
                    rows.append(dict(rec["data"], endpoint_id=endpoint_id))
        return rows

    def anomalies_view(self, *, severity=None, source=None):
        items = []
        engine = self._delivery_engine()
        if engine is not None:
            for event in engine.audit():
                if event["event"] in DELIVERY_ANOMALIES:
                    level, label = DELIVERY_ANOMALIES[event["event"]]
                    items.append({"source": "delivery", "severity": level, "kind": event["event"],
                                  "summary": label, "ref": event.get("delivery_id")})
            for delivery_id, cur in sorted(engine._deliveries().items()):
                if cur["state"] in {"DEAD_LETTER", "FAILED"}:
                    items.append({"source": "delivery", "severity": "critical" if cur["state"] == "DEAD_LETTER" else "high",
                                  "kind": cur["state"], "summary": "delivery " + cur["state"].lower(),
                                  "ref": delivery_id})
                elif cur["state"] == "UNKNOWN_OUTCOME":
                    items.append({"source": "delivery", "severity": "medium", "kind": "UNKNOWN_OUTCOME",
                                  "summary": "delivery awaits reconciliation", "ref": delivery_id})
        for row in self._quarantine():
            items.append({"source": "quarantine", "severity": "high", "kind": row.get("reason"),
                          "summary": "quarantined conflict kept isolated", "ref": row.get("idempotency_key")})
        for endpoint_id, path in sorted((self.sources.get("endpoints") or {}).items()):
            log = os.path.join(path, "audit.jsonl")
            if os.path.isfile(log):
                for rec in AppendLog(log).records():
                    data = rec["data"]
                    if data.get("event") == "DENIED":
                        items.append({"source": "endpoint", "severity": "medium", "kind": "DENIED",
                                      "summary": "endpoint permission denied", "ref": endpoint_id})
                    elif data.get("event") == "SYNC_DEFERRED":
                        items.append({"source": "endpoint", "severity": "low", "kind": "OFFLINE_STALLED",
                                      "summary": "offline sync deferred at cursor "
                                      + str(data.get("detail", {}).get("cursor")), "ref": endpoint_id})
        if severity is not None:
            items = [i for i in items if i["severity"] == severity]
        if source is not None:
            items = [i for i in items if i["source"] == source]
        items.sort(key=lambda i: (SEVERITY_ORDER.get(i["severity"], 9), i["source"], str(i["ref"])))
        counts = {}
        for item in items:
            counts[item["severity"]] = counts.get(item["severity"], 0) + 1
        return {"total": len(items), "by_severity": counts, "items": items}

    def snapshot(self):
        return {"banner": BANNER, "mode": self.mode(), "halt": self.halt_state(),
                "tasks": self.tasks_view(), "receipts": self.receipts_view(),
                "anomalies": self.anomalies_view(), "live_switches": "closed"}

    # --- recovery
    def precheck(self):
        engine = self._delivery_engine()
        recovered = []
        if engine is not None:
            recovered = engine.recover()
        deliveries = self._deliveries()
        reconcile = sorted(k for k, v in deliveries.items()
                           if v["state"] in {"UNKNOWN_OUTCOME", "RECONCILING", "SENDING"})
        quarantined = self._quarantine()
        return {"recovery_scan": recovered, "reconcile_required": reconcile,
                "quarantined": [{"endpoint_id": q.get("endpoint_id"), "idempotency_key": q.get("idempotency_key"),
                                 "reason": q.get("reason")} for q in quarantined],
                "resent": 0, "quarantine_cleared": 0,
                "clear": not reconcile and not quarantined}

    def resume(self, *, operator, reason, acknowledge_anomalies=False):
        self._authorize(operator, "resume")
        if not isinstance(reason, str) or not reason.strip():
            raise PanelError("resume reason required")
        if type(acknowledge_anomalies) is not bool:
            raise PanelError("acknowledge_anomalies must be boolean")
        state = self.halt_state()
        if state["mode"] != "HALTED":
            self._audit("RESUME_REJECTED", operator=operator, reason="not halted")
            raise PanelError("resume applies only while halted")
        check = self.precheck()
        if check["reconcile_required"]:
            self._audit("RESUME_BLOCKED", operator=operator, reason="reconciliation required",
                        reconcile_required=check["reconcile_required"])
            return {"mode": "HALTED", "status": "PRECHECK_BLOCKED", "precheck": check}
        if check["quarantined"] and not acknowledge_anomalies:
            self._audit("RESUME_BLOCKED", operator=operator, reason="quarantined conflicts present",
                        quarantined=len(check["quarantined"]))
            return {"mode": "HALTED", "status": "PRECHECK_BLOCKED", "precheck": check}
        resumed = {"mode": "RUNNING", "reason": reason.strip(), "operator": operator,
                   "generation": state["generation"] + 1}
        write_halt_state(self.state_path, resumed)
        write_halt_state(self.halt_path, resumed)
        self._audit("RESUME", operator=operator, reason=reason.strip(),
                    acknowledged_quarantine=len(check["quarantined"]) if acknowledge_anomalies else 0)
        return {"mode": "RUNNING", "status": "RESUMED", "precheck": check}

    # --- rendering
    def render_text(self):
        snap = self.snapshot()
        tasks, receipts, anomalies = snap["tasks"], snap["receipts"], snap["anomalies"]
        lines = [BANNER, f"mode: {snap['mode']}",
                 f"tasks: total={tasks['total']} " + " ".join(f"{k}={v}" for k, v in tasks["buckets"].items()),
                 f"receipts: acked={receipts['acked']} results={receipts['results']} "
                 f"reconcile_queue={len(receipts['reconcile_queue'])}",
                 f"anomalies: total={anomalies['total']} " + " ".join(
                     f"{k}={v}" for k, v in sorted(anomalies["by_severity"].items()))]
        for endpoint in tasks["endpoints"]:
            lines.append(f"endpoint {endpoint['endpoint_id']}: {endpoint['status']} queued={endpoint.get('queued', 0)}")
        return "\n".join(lines) + "\n"

    def render_html(self):
        snap = self.snapshot()
        esc = html.escape

        def table(headers, rows):
            head = "".join(f"<th>{esc(str(h))}</th>" for h in headers)
            body = "".join("<tr>" + "".join(f"<td>{esc(str(c))}</td>" for c in row) + "</tr>" for row in rows)
            return f"<table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table>"

        tasks, receipts, anomalies = snap["tasks"], snap["receipts"], snap["anomalies"]
        parts = [
            "<!DOCTYPE html><html><head><meta charset=\"utf-8\">",
            "<meta http-equiv=\"Content-Security-Policy\" content=\"default-src 'none'; style-src 'unsafe-inline'\">",
            "<title>Control panel (offline simulation)</title>",
            "<style>body{font-family:sans-serif}table{border-collapse:collapse}td,th{border:1px solid #999;padding:2px 6px}"
            ".banner{background:#fee;padding:6px;font-weight:bold}</style></head><body>",
            f"<p class=\"banner\">{esc(BANNER)}</p>",
            f"<h1>Mode: {esc(snap['mode'])}</h1>",
            "<h2>Tasks</h2>",
            table(["bucket", "count"], sorted(tasks["buckets"].items())),
            table(["id", "state", "source"], [(t["id"], t["state"], t["source"]) for t in tasks["tasks"]]),
            "<h2>Endpoints</h2>",
            table(["endpoint", "status", "outbox cursor", "queued"],
                  [(e["endpoint_id"], e["status"], e.get("outbox_cursor", ""), e.get("queued", "")) for e in tasks["endpoints"]]),
            "<h2>Receipts</h2>",
            table(["delivery", "state", "idempotency key", "ack", "result", "binding"],
                  [(d["delivery_id"], d["state"], d["idempotency_key"], d["ack"], d["result"], d["binding"])
                   for d in receipts["deliveries"]]),
            f"<p>Reconcile queue: {esc(', '.join(receipts['reconcile_queue']) or 'none')}</p>",
            "<h2>Anomalies</h2>",
            table(["severity", "source", "kind", "summary", "ref"],
                  [(a["severity"], a["source"], a["kind"], a["summary"], a["ref"]) for a in anomalies["items"]]),
            "</body></html>\n",
        ]
        return "".join(parts)
