"""P10 synthetic tests for endpoint adapters, offline resume, conflicts and least privilege."""
import os
import sys
import tempfile
import unittest

sys.dont_write_bytecode = True
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from orchestrator import adapters as A  # noqa: E402


def profile(endpoint_id, kind, **kw):
    fields = dict(
        endpoint_id=endpoint_id, endpoint_type=kind,
        capabilities=(A.AdapterCapability("read", True), A.AdapterCapability("write", False)),
        scopes=("scope-one",), actions=("read", "write"), resource_prefixes=("tasks/", "notes/"),
        max_payload_bytes=4096, allow_attachments=False,
    )
    fields.update(kw)
    return A.EndpointProfile(**fields)


class P10(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.hub = A.SimulatedHub()

    def tearDown(self):
        self.tmp.cleanup()

    def adapter(self, endpoint_id="desktop-1", kind=A.EndpointType.DESKTOP, hub=None, **kw):
        prof = kw.pop("profile", None) or profile(endpoint_id, kind)
        return A.SimulatedEndpointAdapter(os.path.join(self.tmp.name, endpoint_id), prof, hub or self.hub, **kw)

    def put(self, ad, key, resource="tasks/a", payload=b"synthetic", revision=0, **kw):
        return ad.enqueue(idempotency_key=key, scope="scope-one", resource=resource, payload=payload,
                          expected_revision=revision, **kw)

    def test_three_endpoint_types_declare_capabilities_and_heartbeat(self):
        for endpoint_id, kind in (("desktop-1", A.EndpointType.DESKTOP), ("laptop-1", A.EndpointType.LAPTOP),
                                  ("executor-1", A.EndpointType.EXECUTOR)):
            ad = self.adapter(endpoint_id, kind, hub=A.SimulatedHub())
            beat = ad.heartbeat()
            self.assertEqual(beat["type"], kind.value)
            self.assertTrue(beat["online"])
            self.assertEqual(beat["capabilities"], ["read", "write"])
            ad.set_online(False)
            self.assertFalse(ad.heartbeat()["online"])

    def test_offline_enqueue_then_ordered_resume(self):
        ad = self.adapter()
        ad.set_online(False)
        self.assertEqual(self.put(ad, "k-1", "tasks/a", b"one", 0)["status"], "QUEUED")
        self.assertEqual(self.put(ad, "k-2", "tasks/b", b"two", 0)["status"], "QUEUED")
        self.assertEqual(ad.sync()["status"], "OFFLINE")
        self.assertEqual(self.hub.send_calls, 0)
        self.assertEqual([i["status"] for i in ad.items()], ["QUEUED", "QUEUED"])
        restarted = self.adapter()
        self.assertEqual([i["idempotency_key"] for i in restarted.items()], ["k-1", "k-2"])
        restarted.set_online(True)
        result = restarted.sync()
        self.assertEqual([p["status"] for p in result["processed"]], ["ACKED", "ACKED"])
        self.assertEqual(result["cursor"], 2)
        self.assertEqual(self.hub.applied, ["k-1", "k-2"])
        self.assertEqual(self.hub.snapshot("tasks/a")["payload"], b"one".hex())

    def test_disconnect_mid_send_reconciles_before_resume(self):
        ad = self.adapter()
        self.put(ad, "k-1", "tasks/a", b"one", 0)
        self.hub.fault = "drop_after_apply"
        result = ad.sync()
        self.assertEqual(result["processed"][-1]["status"], "UNKNOWN_OUTCOME")
        self.assertEqual(self.hub.applied, ["k-1"])
        self.hub.fault = None
        restarted = self.adapter()
        result = restarted.sync()
        self.assertEqual(result["processed"][-1]["status"], "ACKED")
        self.assertEqual(self.hub.applied, ["k-1"])
        self.assertEqual(self.hub.send_calls, 1)
        self.assertIn("RECONCILED", [a["event"] for a in restarted.audit()])

    def test_disconnect_before_apply_retries_only_after_not_found(self):
        ad = self.adapter()
        self.put(ad, "k-1")
        self.hub.fault = "drop_before_apply"
        self.assertEqual(ad.sync()["processed"][-1]["status"], "UNKNOWN_OUTCOME")
        self.assertEqual(self.hub.applied, [])
        self.hub.fault = None
        result = self.adapter().sync()
        self.assertEqual(result["processed"][-1]["status"], "ACKED")
        self.assertEqual(self.hub.applied, ["k-1"])
        self.assertEqual(self.hub.send_calls, 2)

    def test_version_conflict_is_quarantined_and_later_items_continue(self):
        first = self.adapter("desktop-1", A.EndpointType.DESKTOP)
        second = self.adapter("laptop-1", A.EndpointType.LAPTOP)
        self.put(first, "d-1", "tasks/shared", b"desktop", 0)
        self.assertEqual(first.sync()["processed"][-1]["status"], "ACKED")
        before = self.hub.snapshot("tasks/shared")
        self.put(second, "l-1", "tasks/shared", b"laptop", 0)
        self.put(second, "l-2", "notes/ok", b"independent", 0)
        result = second.sync()
        self.assertEqual([p["status"] for p in result["processed"]], ["QUARANTINED", "ACKED"])
        self.assertEqual(self.hub.snapshot("tasks/shared"), before)
        self.assertEqual(self.hub.snapshot("notes/ok")["payload"], b"independent".hex())
        reasons = [q["reason"] for q in second.quarantine()]
        self.assertIn("VERSION_FORK", reasons)
        self.assertEqual(result["cursor"], 2)

    def test_out_of_order_revision_and_same_key_different_payload(self):
        ad = self.adapter()
        self.put(ad, "k-1", "tasks/a", b"one", 5)
        self.assertEqual(ad.sync()["processed"][-1]["status"], "QUARANTINED")
        self.assertEqual(self.hub.snapshot("tasks/a")["revision"], 0)
        self.assertIn("OUT_OF_ORDER", [q["reason"] for q in ad.quarantine()])
        self.assertEqual(self.put(ad, "k-2", "tasks/b", b"one", 0)["status"], "QUEUED")
        self.assertEqual(self.put(ad, "k-2", "tasks/b", b"one", 0)["status"], "DUPLICATE")
        conflict = self.put(ad, "k-2", "tasks/b", b"other", 0)
        self.assertEqual(conflict["status"], "QUARANTINED")
        self.assertEqual(ad.sync()["processed"][-1]["status"], "ACKED")
        self.assertEqual(self.hub.snapshot("tasks/b")["payload"], b"one".hex())

    def test_least_privilege_default_deny_and_traversal(self):
        readonly = profile("executor-1", A.EndpointType.EXECUTOR,
                           capabilities=(A.AdapterCapability("read", True), A.AdapterCapability("write", True)))
        ad = self.adapter(profile=readonly)
        with self.assertRaises(A.Denied):
            self.put(ad, "k-1")
        writer = self.adapter("desktop-1")
        for kwargs in (
            {"resource": "tasks/../secret"},
            {"resource": "/tasks/a"},
            {"resource": "other/a"},
            {"resource": "tasks//a"},
            {"scope": "scope-two"},
            {"endpoint_id": "laptop-1"},
            {"attachments": [{"name": "a.bin", "data": b"x"}]},
            {"payload": b"x" * 5000},
        ):
            fields = dict(idempotency_key="k-x", scope="scope-one", resource="tasks/a", payload=b"x",
                          expected_revision=0)
            fields.update(kwargs)
            with self.assertRaises(A.Denied):
                writer.enqueue(**fields)
        with self.assertRaises(A.Denied):
            writer.grant(actions=("admin",))
        self.assertEqual(writer.items(), [])
        self.assertIn("DENIED", [a["event"] for a in writer.audit()])
        self.assertEqual(writer.read("tasks/a", scope="scope-one")["revision"], 0)

    def test_inbox_cursor_persists_and_isolates_denied_records(self):
        ad = self.adapter()
        results = ad.apply_inbox([
            {"cursor": 1, "scope": "scope-one", "resource": "tasks/a", "idempotency_key": "in-1"},
            {"cursor": 2, "scope": "scope-one", "resource": "../etc", "idempotency_key": "in-2"},
            {"cursor": 3, "scope": "scope-one", "resource": "notes/b", "idempotency_key": "in-3"},
        ])
        self.assertEqual([r["status"] for r in results], ["APPLIED", "QUARANTINED", "APPLIED"])
        restarted = self.adapter()
        self.assertEqual(restarted.checkpoint()["inbox_cursor"], 3)
        again = restarted.apply_inbox([{"cursor": 1, "scope": "scope-one", "resource": "tasks/a"}])
        self.assertEqual(again[0]["status"], "DUPLICATE")

    def test_etag_mismatch_is_quarantined(self):
        ad = self.adapter()
        self.put(ad, "k-1", "tasks/a", b"one", 0)
        ad.sync()
        self.put(ad, "k-2", "tasks/a", b"two", 1, expected_etag="0" * 64)
        self.assertEqual(ad.sync()["processed"][-1]["status"], "QUARANTINED")
        self.assertEqual(self.hub.snapshot("tasks/a")["payload"], b"one".hex())
        self.assertIn("ETAG_MISMATCH", [q["reason"] for q in ad.quarantine()])

    def test_module_has_no_network_clients(self):
        from pathlib import Path
        source = Path(A.__file__).read_text(encoding="utf-8")
        for banned in ("urllib", "http.client", "socket", "requests", "subprocess"):
            self.assertNotIn(banned, source)


if __name__ == "__main__":
    unittest.main()
