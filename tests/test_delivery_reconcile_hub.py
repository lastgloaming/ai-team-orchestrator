"""Strict regression tests for reconcile correlation, unified receipt checks, and hub replay."""
import json
import os
import sys
import tempfile
import unittest
from unittest.mock import Mock

sys.dont_write_bytecode = True
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from orchestrator import adapters as A  # noqa: E402
from orchestrator import delivery as D  # noqa: E402

SENDER, RECIPIENT, ROLE, SCOPE = "sender-a", "receiver-b", "integration", "scope-one"
POLICY = {
    SENDER: {"roles": [ROLE], "recipients": [RECIPIENT], "scopes": [SCOPE],
             "actions": ["stage", "send", "retry", "reconcile"]},
    RECIPIENT: {"roles": [ROLE], "recipients": [SENDER], "scopes": [SCOPE], "actions": ["ack", "result"]},
}


def make_ack(rec, status="ACKED"):
    return {"kind": "ACK", "status": status, "delivery_id": rec["delivery_id"],
            "idempotency_key": rec["idempotency_key"], "payload_hash": rec["payload_hash"],
            "recipient": rec["recipient"], "scope": rec["scope"]}


def make_result(rec, status="DONE"):
    return {"kind": "RESULT", "status": status, "delivery_id": rec["delivery_id"],
            "idempotency_key": rec["idempotency_key"], "payload_hash": rec["payload_hash"],
            "recipient": rec["recipient"], "scope": rec["scope"]}


class ReconcileAndReceiptRegressionTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = os.path.join(self.tmp.name, "delivery")

    def tearDown(self):
        self.tmp.cleanup()

    def engine(self):
        return D.DeliveryEngine(self.dir, POLICY)

    def stage_and_timeout(self, eng, delivery_id="d-1", key="k-1"):
        eng.stage(delivery_id=delivery_id, idempotency_key=key, sender=SENDER, recipient=RECIPIENT,
                  role=ROLE, scope=SCOPE, text="synthetic payload")
        transport = Mock()
        transport.send.side_effect = TimeoutError("synthetic timeout")
        self.assertEqual(eng.send(delivery_id, transport, actor=SENDER)["state"], "UNKNOWN_OUTCOME")
        return transport

    def test_not_found_requires_strict_correlation_before_retry(self):
        bad_replies = [
            {"status": "NOT_FOUND"},
            {"status": "NOT_FOUND", "idempotency_key": "k-other"},
            {"status": "NOT_FOUND", "idempotency_key": "k-other", "delivery_id": "d-other"},
            {"status": "NOT_FOUND", "idempotency_key": "k-1", "delivery_id": "d-other"},
            {"status": "NOT_FOUND", "idempotency_key": "k-1", "payload_hash": "0" * 64},
            {"status": "NOT_FOUND", "idempotency_key": "k-1", "payload_sha256": "0" * 64},
            {"status": "NOT_FOUND", "idempotency_key": "k-1", "attempt": 0},
            {"status": "NOT_FOUND", "idempotency_key": "k-1", "attempt": 2},
            {"status": "NOT_FOUND", "idempotency_key": "k-1", "scope": "other-scope"},
        ]
        for idx, reply in enumerate(bad_replies):
            with self.subTest(reply=reply):
                with tempfile.TemporaryDirectory() as td:
                    eng = D.DeliveryEngine(td, POLICY)
                    transport = self.stage_and_timeout(eng, delivery_id=f"d-{idx}", key="k-1")
                    receiver = Mock()
                    receiver.reconcile.return_value = reply
                    res = eng.reconcile(f"d-{idx}", receiver, actor=SENDER)
                    self.assertEqual(res["state"], "UNKNOWN_OUTCOME")
                    self.assertEqual(res["remote"], "UNCONFIRMED")
                    with self.assertRaises(D.BlindRetryRejected):
                        eng.retry(f"d-{idx}", transport, actor=SENDER)
                    self.assertEqual(transport.send.call_count, 1)
                    events = [a["event"] for a in eng.audit()]
                    self.assertIn("CONFLICT", events)

    def test_valid_correlated_not_found_permits_retry_with_same_key(self):
        eng = self.engine()
        transport = self.stage_and_timeout(eng)
        rec = eng.record("d-1")
        receiver = Mock()
        receiver.reconcile.return_value = {
            "status": "NOT_FOUND", "idempotency_key": "k-1",
            "delivery_id": "d-1", "payload_hash": rec["payload_hash"], "attempt": 1,
        }
        res = eng.reconcile("d-1", receiver, actor=SENDER)
        self.assertEqual(res, {"state": "STAGED", "remote": "NOT_FOUND", "delivery_id": "d-1"})
        transport.send.side_effect = lambda env: {"status": "ACKED", "ack": make_ack(env)}
        self.assertEqual(eng.retry("d-1", transport, actor=SENDER)["state"], "ACKED")
        self.assertEqual(transport.send.call_count, 2)
        self.assertEqual(eng.record("d-1")["idempotency_key"], "k-1")

    def test_contradictory_sync_send_receipts_never_mark_acked(self):
        eng = self.engine()
        eng.stage(delivery_id="d-1", idempotency_key="k-1", sender=SENDER, recipient=RECIPIENT,
                  role=ROLE, scope=SCOPE, text="synthetic")
        transport = Mock()
        transport.send.side_effect = lambda env: {"status": "ACKED", "ack": make_ack(env, status="REJECTED")}
        self.assertEqual(eng.send("d-1", transport, actor=SENDER)["state"], "UNKNOWN_OUTCOME")
        self.assertEqual(eng.status("d-1"), "UNKNOWN_OUTCOME")
        with self.assertRaises(D.BlindRetryRejected):
            eng.retry("d-1", transport, actor=SENDER)
        self.assertIn("CONFLICT", [a["event"] for a in eng.audit()])

        eng.stage(delivery_id="d-2", idempotency_key="k-2", sender=SENDER, recipient=RECIPIENT,
                  role=ROLE, scope=SCOPE, text="synthetic-2")
        transport2 = Mock()
        transport2.send.side_effect = lambda env: {"status": "REJECTED", "ack": make_ack(env, status="ACKED")}
        self.assertEqual(eng.send("d-2", transport2, actor=SENDER)["state"], "UNKNOWN_OUTCOME")

        eng.stage(delivery_id="d-3", idempotency_key="k-3", sender=SENDER, recipient=RECIPIENT,
                  role=ROLE, scope=SCOPE, text="synthetic-3")
        transport3 = Mock()
        transport3.send.side_effect = lambda env: {"status": "REJECTED", "ack": make_ack(env, status="REJECTED")}
        self.assertEqual(eng.send("d-3", transport3, actor=SENDER)["state"], "FAILED")

    def test_reconcile_receipt_contradictions_and_legitimate_rejection(self):
        eng = self.engine()
        self.stage_and_timeout(eng, "d-1", "k-1")
        rec = eng.record("d-1")
        rx = Mock()
        rx.reconcile.return_value = {
            "status": "ACKED", "idempotency_key": "k-1", "delivery_id": "d-1",
            "payload_hash": rec["payload_hash"], "ack": make_ack(rec, status="REJECTED"),
        }
        self.assertEqual(eng.reconcile("d-1", rx, actor=SENDER)["state"], "UNKNOWN_OUTCOME")

        rx.reconcile.return_value = {
            "status": "RECEIVED", "idempotency_key": "k-1", "delivery_id": "d-1",
            "payload_hash": rec["payload_hash"], "conflict": "VERSION_FORK",
        }
        self.assertEqual(eng.reconcile("d-1", rx, actor=SENDER)["state"], "UNKNOWN_OUTCOME")

        rx.reconcile.return_value = {
            "status": "REJECTED", "idempotency_key": "k-1", "delivery_id": "d-1",
            "payload_hash": rec["payload_hash"], "ack": make_ack(rec, status="ACKED"),
        }
        self.assertEqual(eng.reconcile("d-1", rx, actor=SENDER)["state"], "UNKNOWN_OUTCOME")

        rx.reconcile.return_value = {
            "status": "REJECTED", "idempotency_key": "k-1", "delivery_id": "d-1",
            "payload_hash": rec["payload_hash"], "ack": make_ack(rec, status="REJECTED"),
        }
        self.assertEqual(eng.reconcile("d-1", rx, actor=SENDER)["state"], "FAILED")

    def test_terminal_and_acked_states_cannot_be_overwritten_by_late_or_conflicting_receipts(self):
        eng = self.engine()
        eng.stage(delivery_id="d-1", idempotency_key="k-1", sender=SENDER, recipient=RECIPIENT,
                  role=ROLE, scope=SCOPE, text="synthetic")
        transport = Mock()
        transport.send.side_effect = lambda env: {"status": "ACKED", "ack": make_ack(env, status="ACKED")}
        self.assertEqual(eng.send("d-1", transport, actor=SENDER)["state"], "ACKED")
        rec = eng.record("d-1")

        # Duplicate identical ACK is idempotent
        self.assertEqual(eng.record_ack("d-1", make_ack(rec, status="ACKED"), actor=RECIPIENT)["state"], "ACKED")
        # Conflicting REJECTED ACK cannot overwrite ACKED
        with self.assertRaises(D.DeliveryError):
            eng.record_ack("d-1", make_ack(rec, status="REJECTED"), actor=RECIPIENT)
        self.assertEqual(eng.status("d-1"), "ACKED")

        # Complete with RESULT_RECEIVED, then verify late ACK / RESULT / reconcile are all refused
        self.assertEqual(eng.record_result("d-1", make_result(rec, "DONE"), actor=RECIPIENT)["state"],
                         "RESULT_RECEIVED")
        with self.assertRaises(D.DeliveryError):
            eng.record_ack("d-1", make_ack(rec, status="REJECTED"), actor=RECIPIENT)
        with self.assertRaises(D.DeliveryError):
            eng.record_result("d-1", make_result(rec, "FAILED"), actor=RECIPIENT)
        with self.assertRaises(D.DeliveryError):
            eng.reconcile("d-1", Mock(), actor=SENDER)
        self.assertEqual(eng.status("d-1"), "RESULT_RECEIVED")


class SimulatedHubReplayTests(unittest.TestCase):
    def _env(self, delivery_id, key, resource, expected_revision, payload=b"data", expected_etag=None):
        cmd = {"endpoint_id": "ep-1", "resource": resource, "payload": payload.hex(),
               "expected_revision": expected_revision, "expected_etag": expected_etag, "attachments": []}
        text = json.dumps(cmd, sort_keys=True).encode()
        return {"delivery_id": delivery_id, "idempotency_key": key, "payload_hash": D.sha256(text),
                "recipient": "hub", "scope": "scope-one", "text": text}

    def test_conflict_replay_preserves_rejection_and_never_applies(self):
        hub = A.SimulatedHub()
        # OUT_OF_ORDER on missing resource
        env_ooo = self._env("d-ooo", "k-ooo", "tasks/missing", expected_revision=4)
        first = hub.send(env_ooo)
        second = hub.send(env_ooo)
        third = hub.send(env_ooo)
        self.assertEqual(first, {"status": "REJECTED", "reason": "OUT_OF_ORDER"})
        self.assertEqual(second, first)
        self.assertEqual(third, first)
        self.assertEqual(hub.applied, [])
        self.assertEqual(hub.snapshot("tasks/missing")["revision"], 0)
        self.assertEqual(hub.reconcile("k-ooo")["status"], "REJECTED")

        # Valid write applies strictly once even when replayed
        env_ok = self._env("d-ok", "k-ok", "tasks/a", expected_revision=0, payload=b"v1")
        ok1 = hub.send(env_ok)
        ok2 = hub.send(env_ok)
        self.assertEqual(ok1["status"], "ACKED")
        self.assertEqual(ok2, ok1)
        self.assertEqual(hub.applied, ["k-ok"])
        self.assertEqual(hub.snapshot("tasks/a")["revision"], 1)

        # VERSION_FORK replay preserves rejection
        env_fork = self._env("d-fork", "k-fork", "tasks/a", expected_revision=0, payload=b"stale")
        f1 = hub.send(env_fork)
        f2 = hub.send(env_fork)
        self.assertEqual(f1, {"status": "REJECTED", "reason": "VERSION_FORK"})
        self.assertEqual(f2, f1)
        self.assertEqual(hub.snapshot("tasks/a")["payload"], b"v1".hex())

        # ETAG_MISMATCH replay preserves rejection
        env_etag = self._env("d-etag", "k-etag", "tasks/a", expected_revision=1, payload=b"v2", expected_etag="0" * 64)
        e1 = hub.send(env_etag)
        e2 = hub.send(env_etag)
        self.assertEqual(e1, {"status": "REJECTED", "reason": "ETAG_MISMATCH"})
        self.assertEqual(e2, e1)
        self.assertEqual(hub.applied, ["k-ok"])

        # Same key with different payload returns CONFLICT_KEY without overwriting prior outcome
        env_diff = self._env("d-ok", "k-ok", "tasks/a", expected_revision=0, payload=b"tampered")
        self.assertEqual(hub.send(env_diff), {"status": "REJECTED", "reason": "CONFLICT_KEY"})
        self.assertEqual(hub.send(env_ok)["status"], "ACKED")

        # Unknown key reconcile includes idempotency_key correlation
        self.assertEqual(hub.reconcile("k-absent"), {"status": "NOT_FOUND", "idempotency_key": "k-absent"})


if __name__ == "__main__":
    unittest.main()
