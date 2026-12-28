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



    def test_not_found_with_conflict_or_ack_does_not_unlock_retry(self):
        for idx, bad_answer in enumerate([
            {"status": "NOT_FOUND", "idempotency_key": "k-1", "conflict": "HASH_MISMATCH"},
            {"status": "NOT_FOUND", "idempotency_key": "k-1", "conflicts": ["REV_CONFLICT"]},
            {"status": "NOT_FOUND", "idempotency_key": "k-1", "received": True},
            {"status": "NOT_FOUND", "idempotency_key": "k-1", "remote_id": "rem-1"},
            {"status": "NOT_FOUND", "idempotency_key": "k-1", "result": {"status": "ACKED"}},
            {
                "status": "NOT_FOUND", "idempotency_key": "k-1",
                "ack": {"kind": "ACK", "status": "ACKED", "delivery_id": "d-1",
                        "idempotency_key": "k-1", "recipient": "t", "scope": "c"},
            },
        ]):
            with self.subTest(idx=idx, bad_answer=bad_answer):
                with tempfile.TemporaryDirectory() as sub:
                    eng = D.DeliveryEngine(sub, {"s": {"roles": ["r"], "recipients": ["t"], "scopes": ["c"], "actions": ["stage", "send", "retry", "reconcile"]}}, max_attempts=3)
                    eng.stage(delivery_id="d-1", idempotency_key="k-1", sender="s", recipient="t",
                              role="r", scope="c", text="hello")
                    cur = eng.record("d-1")
                    ans = dict(bad_answer)
                    if "ack" in ans:
                        ans["ack"] = dict(ans["ack"], payload_hash=cur["payload_hash"])
                    tx = Mock()
                    tx.send.side_effect = TimeoutError("timeout")
                    self.assertEqual(eng.send("d-1", tx, actor="s")["state"], "UNKNOWN_OUTCOME")
                    rx = Mock()
                    rx.reconcile.return_value = ans
                    res = eng.reconcile("d-1", rx, actor="s")
                    self.assertEqual(res["state"], "UNKNOWN_OUTCOME")
                    with self.assertRaises(D.BlindRetryRejected):
                        eng.retry("d-1", tx, actor="s")

    def test_stale_or_replayed_not_found_cannot_unlock_third_send_while_fresh_not_found_works(self):
        with tempfile.TemporaryDirectory() as sub:
            eng = D.DeliveryEngine(sub, {"s": {"roles": ["r"], "recipients": ["t"], "scopes": ["c"], "actions": ["stage", "send", "retry", "reconcile"]}}, max_attempts=3)
            eng.stage(delivery_id="d-1", idempotency_key="k-1", sender="s", recipient="t",
                      role="r", scope="c", text="hello")
            cur = eng.record("d-1")
            timeout_tx = Mock()
            timeout_tx.send.side_effect = TimeoutError("timeout")

            # Attempt 1 -> timeout -> clean round-1 NOT_FOUND unlocks Attempt 2
            self.assertEqual(eng.send("d-1", timeout_tx, actor="s")["state"], "UNKNOWN_OUTCOME")
            nf_round1 = {
                "status": "NOT_FOUND", "idempotency_key": "k-1",
                "delivery_id": "d-1", "payload_hash": cur["payload_hash"],
                "attempt": 1, "receipt_id": "nf-r1",
            }
            rx = Mock()
            rx.reconcile.return_value = nf_round1
            self.assertEqual(eng.reconcile("d-1", rx, actor="s")["state"], "STAGED")

            # Attempt 2 -> timeout
            self.assertEqual(eng.retry("d-1", timeout_tx, actor="s")["state"], "UNKNOWN_OUTCOME")

            # Replaying round-1 NOT_FOUND (same dict, wrong attempt, or reused receipt_id) must NOT unlock 3rd send
            for stale in [
                nf_round1,
                {"status": "NOT_FOUND", "idempotency_key": "k-1", "attempt": 1, "receipt_id": "nf-r1-copy"},
                {"status": "NOT_FOUND", "idempotency_key": "k-1", "attempt": 2, "receipt_id": "nf-r1"},
            ]:
                rx.reconcile.return_value = stale
                self.assertEqual(eng.reconcile("d-1", rx, actor="s")["state"], "UNKNOWN_OUTCOME")
                with self.assertRaises(D.BlindRetryRejected):
                    eng.retry("d-1", timeout_tx, actor="s")

            # Fresh round-2 NOT_FOUND with matching attempt and new receipt_id legitimately unlocks Attempt 3
            rx.reconcile.return_value = {
                "status": "NOT_FOUND", "idempotency_key": "k-1",
                "delivery_id": "d-1", "payload_hash": cur["payload_hash"],
                "attempt": 2, "receipt_id": "nf-r2",
            }
            self.assertEqual(eng.reconcile("d-1", rx, actor="s")["state"], "STAGED")
            ok_tx = Mock()
            ok_tx.send.side_effect = lambda env: {
                "status": "ACKED",
                "ack": {"kind": "ACK", "status": "ACKED", "delivery_id": env["delivery_id"],
                        "idempotency_key": env["idempotency_key"], "payload_hash": env["payload_hash"],
                        "recipient": env["recipient"], "scope": env["scope"]},
            }
            self.assertEqual(eng.retry("d-1", ok_tx, actor="s")["state"], "ACKED")

    def test_acked_with_conflict_never_succeeds_across_sync_reconcile_and_record_ack(self):
        rules_with_ack = {
            "s": {"roles": ["r"], "recipients": ["t"], "scopes": ["c"],
                  "actions": ["stage", "send", "retry", "reconcile"]},
            "t": {"roles": ["r"], "recipients": ["s"], "scopes": ["c"],
                  "actions": ["ack"]},
        }
        # 1) Sync send returning ACKED + outer conflict or inner ack.conflict
        for mode in ("outer", "inner"):
            with tempfile.TemporaryDirectory() as sub:
                eng = D.DeliveryEngine(sub, rules_with_ack)
                eng.stage(delivery_id="d-1", idempotency_key="k-1", sender="s", recipient="t",
                          role="r", scope="c", text="hello")
                tx = Mock()
                def make_resp(env, m=mode):
                    ack = {"kind": "ACK", "status": "ACKED", "delivery_id": env["delivery_id"],
                           "idempotency_key": env["idempotency_key"], "payload_hash": env["payload_hash"],
                           "recipient": env["recipient"], "scope": env["scope"]}
                    if m == "inner":
                        ack["conflict"] = "INNER_CONFLICT"
                    resp = {"status": "ACKED", "ack": ack}
                    if m == "outer":
                        resp["conflict"] = "OUTER_CONFLICT"
                    return resp
                tx.send.side_effect = make_resp
                res = eng.send("d-1", tx, actor="s")
                self.assertEqual(res["state"], "UNKNOWN_OUTCOME")
                self.assertEqual(eng.status("d-1"), "UNKNOWN_OUTCOME")

        # 2) Reconcile returning ACKED/RECEIVED + outer conflict or inner ack.conflict
        for outer_status in ("ACKED", "RECEIVED"):
            with tempfile.TemporaryDirectory() as sub:
                eng = D.DeliveryEngine(sub, rules_with_ack)
                eng.stage(delivery_id="d-1", idempotency_key="k-1", sender="s", recipient="t",
                          role="r", scope="c", text="hello")
                cur = eng.record("d-1")
                tx = Mock()
                tx.send.side_effect = TimeoutError("timeout")
                eng.send("d-1", tx, actor="s")
                rx = Mock()
                rx.reconcile.return_value = {
                    "status": outer_status, "conflict": "REVISION_CONFLICT",
                    "delivery_id": "d-1", "idempotency_key": "k-1", "payload_hash": cur["payload_hash"],
                    "ack": {"kind": "ACK", "status": "ACKED", "delivery_id": "d-1",
                            "idempotency_key": "k-1", "payload_hash": cur["payload_hash"],
                            "recipient": "t", "scope": "c"},
                }
                res = eng.reconcile("d-1", rx, actor="s")
                self.assertEqual(res["state"], "UNKNOWN_OUTCOME")

        # 3) Async / replay record_ack carrying conflict
        with tempfile.TemporaryDirectory() as sub:
            eng = D.DeliveryEngine(sub, rules_with_ack)
            eng.stage(delivery_id="d-1", idempotency_key="k-1", sender="s", recipient="t",
                      role="r", scope="c", text="hello")
            cur = eng.record("d-1")
            tx = Mock()
            tx.send.side_effect = TimeoutError("timeout")
            eng.send("d-1", tx, actor="s")
            bad_ack = {"kind": "ACK", "status": "ACKED", "conflict": "RECEIPT_CONFLICT",
                       "delivery_id": "d-1", "idempotency_key": "k-1",
                       "payload_hash": cur["payload_hash"], "recipient": "t", "scope": "c"}
            with self.assertRaises(D.Conflict):
                eng.record_ack("d-1", bad_ack, actor="t")
            self.assertEqual(eng.status("d-1"), "UNKNOWN_OUTCOME")

    def test_hub_conflict_five_replays_stay_rejected_and_valid_write_applies_once(self):
        hub = A.SimulatedHub()
        # Conflicting write (expected_revision=1 on missing resource) replayed 5 times -> always REJECTED, applied == 0
        bad_env = self._env("d-bad", "k-bad", "tasks/x", expected_revision=1, payload=b"bad")
        statuses = []
        for _ in range(5):
            resp = hub.send(bad_env)
            statuses.append(resp["status"])
        self.assertEqual(statuses, ["REJECTED"] * 5)
        self.assertEqual(len(hub.applied), 0)
        self.assertEqual(hub.snapshot("tasks/x")["revision"], 0)

        # Valid write replayed 5 times -> always ACKED, applied ONLY once
        good_env = self._env("d-good", "k-good", "tasks/x", expected_revision=0, payload=b"good")
        ok_statuses = []
        for _ in range(5):
            resp = hub.send(good_env)
            ok_statuses.append(resp["status"])
        self.assertEqual(ok_statuses, ["ACKED"] * 5)
        self.assertEqual(len(hub.applied), 1)
        self.assertEqual(hub.snapshot("tasks/x")["revision"], 1)


if __name__ == "__main__":
    unittest.main()
