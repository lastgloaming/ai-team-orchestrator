"""P11 synthetic control panel tests."""
import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.dont_write_bytecode = True
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from orchestrator import adapters as A  # noqa: E402
from orchestrator import control_panel as P  # noqa: E402
from orchestrator.delivery import DeliveryEngine  # noqa: E402

OPERATORS = {"operator-a": ["halt", "resume"], "viewer": []}
SENDER, RECIPIENT = "sender-a", "receiver-b"
POLICY = {
    SENDER: {"roles": ["integration"], "recipients": [RECIPIENT], "scopes": ["scope-one"],
             "actions": ["stage", "send", "retry", "reconcile"]},
}


class Receiver:
    def __init__(self, mode="ack"):
        self.mode = mode
        self.items = {}
        self.sends = 0

    def send(self, envelope):
        self.sends += 1
        self.items[envelope["idempotency_key"]] = envelope
        if self.mode == "timeout":
            raise TimeoutError("synthetic timeout")
        return {"status": "ACKED", "ack": {"kind": "ACK", "status": "ACKED", "delivery_id": envelope["delivery_id"],
                                           "idempotency_key": envelope["idempotency_key"],
                                           "payload_hash": envelope["payload_hash"],
                                           "recipient": envelope["recipient"], "scope": envelope["scope"]}}

    def reconcile(self, key):
        env = self.items.get(key)
        if env is None:
            return {"status": "NOT_FOUND", "idempotency_key": key}
        return {"status": "ACKED", "delivery_id": env["delivery_id"], "payload_hash": env["payload_hash"]}


class P11(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = self.tmp.name
        self.delivery_dir = os.path.join(self.root, "delivery")
        self.engine = DeliveryEngine(self.delivery_dir, POLICY)
        self.endpoint_dir = os.path.join(self.root, "desktop-1")
        self.hub = A.SimulatedHub()
        self.adapter = A.SimulatedEndpointAdapter(self.endpoint_dir, A.EndpointProfile(
            endpoint_id="desktop-1", endpoint_type=A.EndpointType.DESKTOP,
            capabilities=(A.AdapterCapability("read", True), A.AdapterCapability("write", False)),
            scopes=("scope-one",), actions=("read", "write"), resource_prefixes=("tasks/",),
            max_payload_bytes=4096), self.hub)
        self.panel_dir = os.path.join(self.root, "panel")

    def tearDown(self):
        self.tmp.cleanup()

    def panel(self, tasks=None):
        return P.ControlPanel(self.panel_dir, operators=OPERATORS, sources={
            "delivery_dir": self.delivery_dir,
            "endpoints": {"desktop-1": self.endpoint_dir},
            "tasks": tasks if tasks is not None else [
                {"id": "t-1", "state": "READY"}, {"id": "t-2", "state": "CLAIMED"},
                {"id": "t-3", "state": "BLOCKED"}, {"id": "t-4", "state": "DONE"},
                {"id": "<script>alert(1)</script>", "state": "READY"}],
        })

    def stage(self, delivery_id, key, text="synthetic text"):
        self.engine.stage(delivery_id=delivery_id, idempotency_key=key, sender=SENDER, recipient=RECIPIENT,
                          role="integration", scope="scope-one", text=text)

    def test_task_receipt_and_anomaly_views(self):
        self.stage("d-1", "k-1")
        self.engine.send("d-1", Receiver(), actor=SENDER)
        self.stage("d-2", "k-2")
        self.engine.send("d-2", Receiver(mode="timeout"), actor=SENDER)
        self.adapter.enqueue(idempotency_key="a-1", scope="scope-one", resource="tasks/a", payload=b"one",
                             expected_revision=0)
        self.adapter.sync()
        self.adapter.enqueue(idempotency_key="a-2", scope="scope-one", resource="tasks/a", payload=b"two",
                             expected_revision=0)
        self.adapter.sync()
        with self.assertRaises(A.Denied):
            self.adapter.read("../x", scope="scope-one")
        panel = self.panel()
        tasks = panel.tasks_view()
        self.assertEqual(tasks["total"], 5)
        self.assertEqual(tasks["buckets"]["pending"], 2)
        self.assertEqual(tasks["buckets"]["in_progress"], 1)
        self.assertEqual(tasks["buckets"]["blocked"], 1)
        self.assertEqual(tasks["buckets"]["done"], 1)
        self.assertEqual(tasks["endpoints"][0]["endpoint_id"], "desktop-1")
        receipts = panel.receipts_view()
        self.assertEqual(receipts["acked"], 1)
        self.assertEqual(receipts["reconcile_queue"], ["d-2"])
        self.assertTrue(all(d["binding"] == "BOUND" for d in receipts["deliveries"]))
        anomalies = panel.anomalies_view()
        kinds = {a["kind"] for a in anomalies["items"]}
        self.assertIn("UNKNOWN_OUTCOME", kinds)
        self.assertIn("VERSION_FORK", kinds)
        self.assertIn("DENIED", kinds)
        high = panel.anomalies_view(severity="high")
        self.assertTrue(high["items"] and all(a["severity"] == "high" for a in high["items"]))
        quarantined = panel.anomalies_view(source="quarantine")
        self.assertTrue(all(a["source"] == "quarantine" for a in quarantined["items"]))

    def test_halt_persists_across_restart_and_blocks_dispatch_and_send(self):
        panel = self.panel()
        self.assertEqual(panel.halt(operator="operator-a", reason="synthetic stop")["mode"], "HALTED")
        restarted = self.panel()
        self.assertEqual(restarted.mode(), "HALTED")
        with self.assertRaises(P.PanelError):
            restarted.guard_dispatch()
        self.stage("d-1", "k-1")
        rx = Receiver()
        with self.assertRaises(P.PanelError):
            restarted.guarded_send(self.engine, "d-1", rx, actor=SENDER)
        self.assertEqual(rx.sends, 0)
        self.assertEqual(self.engine.status("d-1"), "STAGED")
        self.adapter.enqueue(idempotency_key="a-1", scope="scope-one", resource="tasks/a", payload=b"one",
                             expected_revision=0)
        with self.assertRaises(P.PanelError):
            restarted.guarded_sync(self.adapter)
        self.assertEqual(self.hub.send_calls, 0)
        events = [a["event"] for a in restarted.audit()]
        self.assertIn("HALT", events)
        self.assertGreaterEqual(events.count("BLOCKED_BY_HALT"), 3)

    def test_unauthorized_halt_and_resume_are_denied(self):
        panel = self.panel()
        for operator in ("viewer", "unknown", None):
            with self.assertRaises(P.Denied):
                panel.halt(operator=operator, reason="no")
        self.assertEqual(panel.mode(), "RUNNING")
        panel.halt(operator="operator-a", reason="stop")
        with self.assertRaises(P.Denied):
            panel.resume(operator="viewer", reason="no")
        self.assertEqual(self.panel().mode(), "HALTED")
        with self.assertRaises(P.PanelError):
            panel.halt(operator="operator-a", reason="  ")

    def test_resume_blocks_until_reconciled_and_keeps_quarantine(self):
        self.stage("d-2", "k-2")
        rx = Receiver(mode="timeout")
        self.engine.send("d-2", rx, actor=SENDER)
        self.adapter.enqueue(idempotency_key="a-1", scope="scope-one", resource="tasks/a", payload=b"one",
                             expected_revision=0)
        self.adapter.sync()
        self.adapter.enqueue(idempotency_key="a-2", scope="scope-one", resource="tasks/a", payload=b"two",
                             expected_revision=0)
        self.adapter.sync()
        quarantine_before = Path(self.endpoint_dir, "quarantine.jsonl").read_bytes()
        panel = self.panel()
        panel.halt(operator="operator-a", reason="stop")
        blocked = panel.resume(operator="operator-a", reason="resume", acknowledge_anomalies=True)
        self.assertEqual(blocked["status"], "PRECHECK_BLOCKED")
        self.assertEqual(blocked["precheck"]["reconcile_required"], ["d-2"])
        self.assertEqual(panel.mode(), "HALTED")
        self.engine.reconcile("d-2", rx, actor=SENDER)
        blocked = panel.resume(operator="operator-a", reason="resume")
        self.assertEqual(blocked["status"], "PRECHECK_BLOCKED")
        self.assertEqual(len(blocked["precheck"]["quarantined"]), 1)
        sends_before = rx.sends
        resumed = panel.resume(operator="operator-a", reason="resume", acknowledge_anomalies=True)
        self.assertEqual(resumed["status"], "RESUMED")
        self.assertEqual(self.panel().mode(), "RUNNING")
        self.assertEqual(rx.sends, sends_before)
        self.assertEqual(Path(self.endpoint_dir, "quarantine.jsonl").read_bytes(), quarantine_before)
        self.assertEqual(resumed["precheck"]["resent"], 0)
        self.assertTrue(panel.dispatch_allowed())

    def test_html_is_escaped_offline_and_text_summary(self):
        panel = self.panel()
        page = panel.render_html()
        self.assertNotIn("<script>", page)
        self.assertIn("&lt;script&gt;alert(1)&lt;/script&gt;", page)
        self.assertIn(P.BANNER, page)
        for banned in ("http://", "https://", "<link", "src=", "@import"):
            self.assertNotIn(banned, page)
        text = panel.render_text()
        self.assertTrue(text.startswith(P.BANNER))
        self.assertIn("mode: RUNNING", text)
        snap = panel.snapshot()
        self.assertEqual(snap["live_switches"], "closed")

    def test_audit_chain_detects_tampering(self):
        panel = self.panel()
        panel.halt(operator="operator-a", reason="stop")
        panel.resume(operator="operator-a", reason="resume")
        self.assertTrue(panel.verify_audit())
        path = Path(self.panel_dir, "audit.jsonl")
        path.write_bytes(path.read_bytes().replace(b'"HALT"', b'"HALX"', 1))
        self.assertFalse(panel.verify_audit())

    def test_intake_projection_is_included_when_configured(self):
        panel = P.ControlPanel(self.panel_dir, operators=OPERATORS, sources={
            "intake": {"directory": os.path.join(self.root, "missing-intake"), "repo": "fixture-owner/example-ledger",
                       "pr": 47}})
        intake = panel.tasks_view()["intake"]
        self.assertEqual(intake["status"], "UNCONFIRMED")
        self.assertEqual(intake["delivery"], "BLOCKED")
        self.assertFalse(os.path.exists(os.path.join(self.root, "missing-intake")))


if __name__ == "__main__":
    unittest.main()
