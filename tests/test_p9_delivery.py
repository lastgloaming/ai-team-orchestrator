"""P9 synthetic delivery tests: lossless content, identity, dedup, receipts, chunks, recovery."""
import hashlib
import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.dont_write_bytecode = True
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from orchestrator import delivery as D  # noqa: E402

SENDER, RECIPIENT, ROLE, SCOPE = "sender-a", "receiver-b", "integration", "scope-one"
POLICY = {
    SENDER: {"roles": [ROLE], "recipients": [RECIPIENT], "scopes": [SCOPE],
             "actions": ["stage", "send", "retry", "reconcile"]},
    RECIPIENT: {"roles": [ROLE], "recipients": [SENDER], "scopes": [SCOPE], "actions": ["ack", "result"]},
    "intruder": {"roles": [ROLE], "recipients": [RECIPIENT], "scopes": ["other-scope"],
                 "actions": ["stage", "send", "retry", "reconcile"]},
}


def intake_digest(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


class Receiver:
    """Simulated receiver keyed by idempotency key. Records every accepted delivery."""

    def __init__(self, mode="ack", store=True):
        self.mode, self.store = mode, store
        self.items = {}
        self.sends = 0
        self.reconciles = 0

    def send(self, envelope):
        self.sends += 1
        key = envelope["idempotency_key"]
        if self.mode == "reject":
            return {"status": "REJECTED"}
        if self.store:
            prior = self.items.get(key)
            if prior is None:
                self.items[key] = {"envelope": envelope, "acked": self.mode == "ack", "count": 1}
            else:
                prior["count"] += 1
        if self.mode == "timeout":
            raise TimeoutError("synthetic timeout after send")
        if self.mode == "drop":
            raise ConnectionError("synthetic disconnect after send")
        if self.mode == "lost":
            raise TimeoutError("synthetic timeout before receipt")
        item = self.items[key]
        return {"status": "ACKED", "ack": ack_for(item["envelope"])}

    def reconcile(self, key):
        self.reconciles += 1
        if self.mode == "reconcile-error":
            raise TimeoutError("synthetic reconcile failure")
        item = self.items.get(key)
        if item is None:
            return {"status": "NOT_FOUND", "idempotency_key": key}
        env = item["envelope"]
        answer = {"status": "ACKED" if item["acked"] else "RECEIVED", "delivery_id": env["delivery_id"],
                  "payload_hash": env["payload_hash"]}
        if item["acked"]:
            answer["ack"] = ack_for(env)
        return answer


def ack_for(env, status="ACKED"):
    return {"kind": "ACK", "status": status, "delivery_id": env["delivery_id"],
            "idempotency_key": env["idempotency_key"], "payload_hash": env["payload_hash"],
            "recipient": env["recipient"], "scope": env["scope"]}


def result_for(record, status="DONE"):
    return {"kind": "RESULT", "status": status, "delivery_id": record["delivery_id"],
            "idempotency_key": record["idempotency_key"], "payload_hash": record["payload_hash"],
            "recipient": record["recipient"], "scope": record["scope"]}


class P9(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = os.path.join(self.tmp.name, "delivery")

    def tearDown(self):
        self.tmp.cleanup()

    def engine(self, **kw):
        return D.DeliveryEngine(self.dir, POLICY, chunk_size=kw.pop("chunk_size", 8), **kw)

    def stage(self, eng, delivery_id="d-1", key="k-1", text="synthetic original text 原文", attachments=None,
              **kw):
        fields = dict(delivery_id=delivery_id, idempotency_key=key, sender=SENDER, recipient=RECIPIENT,
                      role=ROLE, scope=SCOPE, text=text, attachments=attachments,
                      intake_digest=intake_digest(text) if isinstance(text, str) else None)
        fields.update(kw)
        return eng.stage(**fields)

    def test_lossless_text_and_attachments_bound_to_intake_digest(self):
        eng = self.engine()
        text = "synthetic 原文\nsecond line\n"
        atts = [{"name": "a.bin", "data": bytes(range(256)) * 3}, {"name": "empty.txt", "data": b""}]
        self.assertEqual(self.stage(eng, text=text, attachments=atts)["state"], "STAGED")
        restored = self.engine().restore("d-1")
        self.assertEqual(restored["text"], text.encode("utf-8"))
        self.assertEqual(restored["attachments"], atts)
        manifest = eng.manifest("d-1")
        self.assertEqual(manifest["intake_digest"], intake_digest(text))
        self.assertGreater(manifest["text"]["count"], 1)

    def test_intake_digest_mismatch_and_tampering_are_rejected(self):
        eng = self.engine()
        with self.assertRaises(D.IntegrityError):
            self.stage(eng, intake_digest=intake_digest("different"))
        self.assertIsNone(eng.status("d-1"))
        self.stage(eng)
        digest = eng.record("d-1")["text_digest"]
        path = Path(self.dir, "objects", digest)
        path.write_bytes(b"tampered")
        with self.assertRaises(D.IntegrityError):
            eng.restore("d-1")
        self.assertIn("INTEGRITY_REJECTED", [a["event"] for a in eng.audit()])

    def test_identity_and_scope_fail_closed(self):
        eng = self.engine()
        for change in ({"sender": "unknown"}, {"recipient": "elsewhere"}, {"role": "writer"},
                       {"scope": "other-scope"}, {"sender": "intruder"}, {"scope": ""}):
            with self.assertRaises(D.Denied):
                self.stage(eng, **change)
        self.assertIsNone(eng.status("d-1"))
        self.stage(eng)
        rx = Receiver()
        with self.assertRaises(D.Denied):
            eng.send("d-1", rx, actor=RECIPIENT)
        with self.assertRaises(D.Denied):
            eng.send("d-1", rx, actor="intruder")
        self.assertEqual(rx.sends, 0)
        self.assertEqual(eng.status("d-1"), "STAGED")
        self.assertIn("DENIED", [a["event"] for a in eng.audit()])

    def test_dedup_same_payload_and_conflict_on_different_payload(self):
        eng = self.engine()
        self.assertEqual(self.stage(eng)["status"], "STAGED")
        self.assertEqual(self.stage(eng)["status"], "DUPLICATE")
        with self.assertRaises(D.Conflict):
            self.stage(eng, text="synthetic changed")
        with self.assertRaises(D.Conflict):
            self.stage(eng, delivery_id="d-2")
        with self.assertRaises(D.Conflict):
            self.stage(eng, key="k-2")
        self.assertEqual(eng.restore("d-1")["text"], "synthetic original text 原文".encode())
        self.assertIsNone(eng.status("d-2"))

    def test_ack_and_result_lifecycle(self):
        eng = self.engine()
        self.stage(eng)
        rx = Receiver()
        self.assertEqual(eng.send("d-1", rx, actor=SENDER)["state"], "ACKED")
        rec = eng.record("d-1")
        self.assertEqual(rec["history"], ["STAGED", "SENDING", "ACKED"])
        with self.assertRaises(D.Denied):
            eng.record_result("d-1", result_for(rec), actor=SENDER)
        bad = dict(result_for(rec), payload_hash="0" * 64)
        with self.assertRaises(D.DeliveryError):
            eng.record_result("d-1", bad, actor=RECIPIENT)
        self.assertEqual(eng.status("d-1"), "ACKED")
        self.assertEqual(eng.record_result("d-1", result_for(rec), actor=RECIPIENT)["state"], "RESULT_RECEIVED")
        with self.assertRaises(D.BlindRetryRejected):
            eng.send("d-1", rx, actor=SENDER)
        self.assertEqual(rx.sends, 1)

    def test_result_before_ack_and_failed_result(self):
        eng = self.engine()
        self.stage(eng)
        with self.assertRaises(D.DeliveryError):
            eng.record_result("d-1", result_for(eng.record("d-1")), actor=RECIPIENT)
        eng.send("d-1", Receiver(), actor=SENDER)
        self.assertEqual(eng.record_result("d-1", result_for(eng.record("d-1"), "FAILED"),
                                           actor=RECIPIENT)["state"], "FAILED")

    def test_receiver_rejection_is_failed(self):
        eng = self.engine()
        self.stage(eng)
        self.assertEqual(eng.send("d-1", Receiver(mode="reject"), actor=SENDER)["state"], "FAILED")

    def test_chunks_out_of_order_duplicates_and_corruption(self):
        eng = self.engine(chunk_size=5)
        data = bytes(range(23))
        self.stage(eng, attachments=[{"name": "blob.bin", "data": data}])
        part = eng.manifest("d-1")["attachments"][0]
        pieces = D.split_chunks(data, 5)
        chunks = [(i, p, hashlib.sha256(p).hexdigest()) for i, p in enumerate(pieces)]
        shuffled = list(reversed(chunks)) + [chunks[2], chunks[0]]
        self.assertEqual(eng.receive_chunks("d-1", "blob.bin", shuffled), data)
        with self.assertRaises(D.IntegrityError):
            eng.receive_chunks("d-1", "blob.bin", chunks[:-1])
        bad = list(chunks)
        bad[1] = (1, b"xxxxx", hashlib.sha256(b"xxxxx").hexdigest())
        with self.assertRaises(D.IntegrityError):
            eng.receive_chunks("d-1", "blob.bin", bad)
        conflict = list(chunks) + [(1, b"yyyyy", hashlib.sha256(b"yyyyy").hexdigest())]
        with self.assertRaises((D.IntegrityError, D.Conflict)):
            eng.receive_chunks("d-1", "blob.bin", conflict)
        self.assertEqual(part["count"], 5)

    def test_unknown_outcome_blocks_blind_retry_until_not_found(self):
        eng = self.engine()
        self.stage(eng)
        rx = Receiver(mode="lost", store=False)
        self.assertEqual(eng.send("d-1", rx, actor=SENDER)["state"], "UNKNOWN_OUTCOME")
        for call in (eng.send, eng.retry):
            with self.assertRaises(D.BlindRetryRejected):
                call("d-1", rx, actor=SENDER)
        self.assertEqual(rx.sends, 1)
        restarted = self.engine()
        self.assertEqual(restarted.recover(), [])
        with self.assertRaises(D.BlindRetryRejected):
            restarted.retry("d-1", rx, actor=SENDER)
        self.assertEqual(restarted.reconcile("d-1", rx, actor=SENDER),
                         {"state": "STAGED", "remote": "NOT_FOUND", "delivery_id": "d-1"})
        with self.assertRaises(D.BlindRetryRejected):
            restarted.send("d-1", rx, actor=SENDER)
        rx.mode, rx.store = "ack", True
        self.assertEqual(restarted.retry("d-1", rx, actor=SENDER)["state"], "ACKED")
        self.assertEqual(rx.sends, 2)
        self.assertEqual(restarted.record("d-1")["idempotency_key"], "k-1")

    def test_reconcile_received_or_acked_never_redelivers(self):
        for mode in ("timeout", "drop"):
            with self.subTest(mode=mode):
                self.tearDown()
                self.setUp()
                eng = self.engine()
                self.stage(eng)
                rx = Receiver(mode=mode)
                self.assertEqual(eng.send("d-1", rx, actor=SENDER)["state"], "UNKNOWN_OUTCOME")
                with self.assertRaises(D.BlindRetryRejected):
                    eng.retry("d-1", rx, actor=SENDER)
                answer = eng.reconcile("d-1", rx, actor=SENDER)
                self.assertEqual(answer["state"], "ACKED")
                self.assertIn(answer["remote"], {"RECEIVED", "ACKED"})
                with self.assertRaises(D.BlindRetryRejected):
                    eng.retry("d-1", rx, actor=SENDER)
                self.assertEqual(rx.sends, 1)
                self.assertEqual(rx.items["k-1"]["count"], 1)

    def test_reconcile_failure_keeps_unknown_and_blocks_retry(self):
        eng = self.engine()
        self.stage(eng)
        rx = Receiver(mode="lost", store=False)
        eng.send("d-1", rx, actor=SENDER)
        rx.mode = "reconcile-error"
        self.assertEqual(eng.reconcile("d-1", rx, actor=SENDER)["state"], "UNKNOWN_OUTCOME")
        with self.assertRaises(D.BlindRetryRejected):
            eng.retry("d-1", rx, actor=SENDER)

    def test_crash_while_sending_recovers_to_unknown_without_resend(self):
        eng = self.engine(crash_at="after_sending")
        self.stage(eng)
        rx = Receiver()
        with self.assertRaises(D.Crash):
            eng.send("d-1", rx, actor=SENDER)
        self.assertEqual(rx.sends, 0)
        restarted = self.engine()
        self.assertEqual(restarted.status("d-1"), "SENDING")
        self.assertEqual(restarted.recover(), ["d-1"])
        self.assertEqual(restarted.status("d-1"), "UNKNOWN_OUTCOME")
        with self.assertRaises(D.BlindRetryRejected):
            restarted.send("d-1", rx, actor=SENDER)
        self.assertEqual(restarted.reconcile("d-1", rx, actor=SENDER)["remote"], "NOT_FOUND")
        self.assertEqual(restarted.retry("d-1", rx, actor=SENDER)["state"], "ACKED")
        self.assertEqual(rx.sends, 1)

    def test_crash_after_transport_does_not_duplicate_delivery(self):
        eng = self.engine(crash_at="after_transport")
        self.stage(eng)
        rx = Receiver()
        with self.assertRaises(D.Crash):
            eng.send("d-1", rx, actor=SENDER)
        restarted = self.engine()
        restarted.recover()
        self.assertEqual(restarted.status("d-1"), "UNKNOWN_OUTCOME")
        self.assertEqual(restarted.reconcile("d-1", rx, actor=SENDER)["state"], "ACKED")
        self.assertEqual(rx.sends, 1)
        self.assertEqual(rx.items["k-1"]["count"], 1)

    def test_crash_during_reconcile_returns_to_unknown(self):
        eng = self.engine()
        self.stage(eng)
        rx = Receiver(mode="timeout")
        eng.send("d-1", rx, actor=SENDER)
        crashing = self.engine(crash_at="during_reconcile")
        with self.assertRaises(D.Crash):
            crashing.reconcile("d-1", rx, actor=SENDER)
        restarted = self.engine()
        self.assertEqual(restarted.recover(), ["d-1"])
        self.assertEqual(restarted.status("d-1"), "UNKNOWN_OUTCOME")
        with self.assertRaises(D.BlindRetryRejected):
            restarted.retry("d-1", rx, actor=SENDER)

    def test_torn_wal_tail_is_recovered(self):
        eng = self.engine()
        self.stage(eng)
        with open(os.path.join(self.dir, "wal.jsonl"), "ab") as fh:
            fh.write(b'{"seq":2,"type"')
        restarted = self.engine()
        restarted.recover()
        self.assertEqual(restarted.status("d-1"), "STAGED")
        self.assertEqual(self.stage(restarted, delivery_id="d-2", key="k-2")["status"], "STAGED")

    def test_wal_corruption_is_detected(self):
        eng = self.engine()
        self.stage(eng)
        path = Path(self.dir, "wal.jsonl")
        path.write_bytes(path.read_bytes().replace(b'"STAGE"', b'"STAGX"', 1))
        with self.assertRaises(D.IntegrityError):
            self.engine().status("d-1")

    def test_audit_is_append_only_and_records_lifecycle(self):
        eng = self.engine()
        self.stage(eng)
        rx = Receiver(mode="timeout")
        eng.send("d-1", rx, actor=SENDER)
        eng.reconcile("d-1", rx, actor=SENDER)
        events = [a["event"] for a in eng.audit()]
        for expected in ("STAGED", "SEND", "TIMEOUT", "RECONCILE_START", "RECONCILED"):
            self.assertIn(expected, events)
        before = Path(self.dir, "audit.jsonl").read_bytes()
        eng.audit()
        self.assertTrue(Path(self.dir, "audit.jsonl").read_bytes().startswith(before))
        self.assertNotIn(b"token", before)

    def test_attempt_limit_moves_to_dead_letter(self):
        eng = self.engine(max_attempts=1)
        self.stage(eng)
        rx = Receiver(mode="lost", store=False)
        eng.send("d-1", rx, actor=SENDER)
        self.assertEqual(eng.reconcile("d-1", rx, actor=SENDER)["state"], "DEAD_LETTER")
        with self.assertRaises(D.BlindRetryRejected):
            eng.retry("d-1", rx, actor=SENDER)

    def test_no_live_switch_or_network_in_module(self):
        source = Path(D.__file__).read_text()
        for banned in ("urllib", "http.client", "socket", "requests", "subprocess"):
            self.assertNotIn(banned, source)


if __name__ == "__main__":
    unittest.main()
