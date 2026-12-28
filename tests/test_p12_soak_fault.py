"""P12 synthetic soak and fault-injection tests."""
import hashlib
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path

sys.dont_write_bytecode = True
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from orchestrator import adapters as A  # noqa: E402
from orchestrator import control_panel as P  # noqa: E402
from orchestrator import upgrade_rollback as U  # noqa: E402
from orchestrator.delivery import (BlindRetryRejected, ChunkBuffer, Crash, DeliveryEngine, IntegrityError,  # noqa: E402
                                   chunk_manifest, split_chunks)

SENDER, RECIPIENT = "sender-a", "receiver-b"
POLICY = {
    SENDER: {"roles": ["integration"], "recipients": [RECIPIENT], "scopes": ["scope-one"],
             "actions": ["stage", "send", "retry", "reconcile"]},
    RECIPIENT: {"roles": ["integration"], "recipients": [SENDER], "scopes": ["scope-one"],
                "actions": ["ack", "result"]},
}
SOAK_ROUNDS = 50
METRICS = {}


class Receiver:
    def __init__(self):
        self.mode = "ack"
        self.items = {}
        self.sends = 0

    def send(self, envelope):
        self.sends += 1
        key = envelope["idempotency_key"]
        if self.mode != "lost":
            self.items.setdefault(key, envelope)
        if self.mode in {"timeout", "lost"}:
            raise TimeoutError("synthetic timeout")
        return {"status": "ACKED", "ack": self.ack(envelope)}

    @staticmethod
    def ack(envelope):
        return {"kind": "ACK", "status": "ACKED", "delivery_id": envelope["delivery_id"],
                "idempotency_key": envelope["idempotency_key"], "payload_hash": envelope["payload_hash"],
                "recipient": envelope["recipient"], "scope": envelope["scope"]}

    def reconcile(self, key):
        env = self.items.get(key)
        if env is None:
            return {"status": "NOT_FOUND", "idempotency_key": key}
        if self.mode == "received":
            return {"status": "RECEIVED", "delivery_id": env["delivery_id"], "payload_hash": env["payload_hash"]}
        return {"status": "ACKED", "delivery_id": env["delivery_id"], "payload_hash": env["payload_hash"],
                "ack": self.ack(env)}


def profile(endpoint_id, kind):
    return A.EndpointProfile(endpoint_id=endpoint_id, endpoint_type=kind,
                             capabilities=(A.AdapterCapability("read", True), A.AdapterCapability("write", False)),
                             scopes=("scope-one",), actions=("read", "write"), resource_prefixes=("tasks/", "notes/"),
                             max_payload_bytes=65536)


def tree(root):
    out = {}
    for base, dirs, files in os.walk(root):
        dirs[:] = [d for d in dirs if not (base == root and d == "snapshots")]
        for name in files:
            path = os.path.join(base, name)
            rel = os.path.relpath(path, root)
            if rel == "upgrade_audit.jsonl":
                continue
            data = Path(path).read_bytes()
            out[rel] = (len(data), hashlib.sha256(data).hexdigest())
    return out


class P12(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = self.tmp.name

    def tearDown(self):
        self.tmp.cleanup()

    def engine(self, name="delivery", **kw):
        return DeliveryEngine(os.path.join(self.root, name), POLICY, chunk_size=16, **kw)

    def stage(self, engine, delivery_id, key, text):
        return engine.stage(delivery_id=delivery_id, idempotency_key=key, sender=SENDER, recipient=RECIPIENT,
                            role="integration", scope="scope-one", text=text,
                            attachments=[{"name": "part.bin", "data": text.encode() * 3}])

    # --- soak
    def test_soak_end_to_end(self):
        engine = self.engine()
        hub = A.SimulatedHub()
        endpoints = {name: A.SimulatedEndpointAdapter(os.path.join(self.root, name), profile(name, kind), hub)
                     for name, kind in (("desktop-1", A.EndpointType.DESKTOP), ("laptop-1", A.EndpointType.LAPTOP),
                                        ("executor-1", A.EndpointType.EXECUTOR))}
        panel = P.ControlPanel(os.path.join(self.root, "panel"), operators={"op": ["halt", "resume"]}, sources={
            "delivery_dir": os.path.join(self.root, "delivery"),
            "endpoints": {name: os.path.join(self.root, name) for name in endpoints}})
        receiver = Receiver()
        deliveries = chunks = syncs = 0
        started = time.monotonic()
        for rnd in range(SOAK_ROUNDS):
            for n in range(4):
                delivery_id, key = f"d-{rnd}-{n}", f"k-{rnd}-{n}"
                text = f"synthetic message {rnd}-{n} " + "payload " * (n + 1)
                self.stage(engine, delivery_id, key, text)
                self.assertEqual(engine.send(delivery_id, receiver, actor=SENDER)["state"], "ACKED")
                rec = engine.record(delivery_id)
                result = {"kind": "RESULT", "status": "DONE", "delivery_id": delivery_id, "idempotency_key": key,
                          "payload_hash": rec["payload_hash"], "recipient": RECIPIENT, "scope": "scope-one"}
                self.assertEqual(engine.record_result(delivery_id, result, actor=RECIPIENT)["state"], "RESULT_RECEIVED")
                restored = engine.restore(delivery_id)
                self.assertEqual(restored["text"], text.encode())
                manifest = engine.manifest(delivery_id)["text"]
                pieces = split_chunks(text.encode(), manifest["chunk_size"])
                shuffled = [(i, p, hashlib.sha256(p).hexdigest()) for i, p in reversed(list(enumerate(pieces)))]
                self.assertEqual(engine.receive_chunks(delivery_id, "text", shuffled + shuffled[:1]), text.encode())
                chunks += len(pieces)
                deliveries += 1
            for index, (name, adapter) in enumerate(endpoints.items()):
                adapter.enqueue(idempotency_key=f"{name}-{rnd}", scope="scope-one", resource=f"tasks/{name}",
                                payload=f"round {rnd}".encode(), expected_revision=rnd)
                if rnd % 10 == 9:
                    adapter.set_online(False)
                    self.assertEqual(adapter.sync()["status"], "OFFLINE")
                    adapter.set_online(True)
                self.assertEqual(adapter.sync()["processed"][-1]["status"], "ACKED")
                syncs += 1
            audit = engine.audit_log.records()
            self.assertEqual([r["seq"] for r in audit], list(range(1, len(audit) + 1)))
            snap = panel.snapshot()
            self.assertEqual(snap["receipts"]["results"], deliveries)
            self.assertEqual(snap["receipts"]["reconcile_queue"], [])
            self.assertEqual(snap["mode"], "RUNNING")
        elapsed = time.monotonic() - started
        METRICS.update(rounds=SOAK_ROUNDS, deliveries=deliveries, chunks=chunks, endpoint_syncs=syncs,
                       messages=deliveries + syncs, seconds=round(elapsed, 3))
        self.assertGreaterEqual(deliveries + syncs, 200)
        self.assertEqual(len(hub.applied), SOAK_ROUNDS * 3)
        print(f"\nP12 soak metrics: {METRICS}")

    # --- faults
    def test_timeout_blocks_blind_retry_and_reconciles(self):
        engine = self.engine()
        rx = Receiver()
        self.stage(engine, "d-1", "k-1", "synthetic one")
        rx.mode = "timeout"
        self.assertEqual(engine.send("d-1", rx, actor=SENDER)["state"], "UNKNOWN_OUTCOME")
        with self.assertRaises(BlindRetryRejected):
            engine.retry("d-1", rx, actor=SENDER)
        rx.mode = "received"
        self.assertEqual(engine.reconcile("d-1", rx, actor=SENDER)["state"], "ACKED")
        self.assertEqual(rx.sends, 1)

        self.stage(engine, "d-2", "k-2", "synthetic two")
        rx.mode = "lost"
        self.assertEqual(engine.send("d-2", rx, actor=SENDER)["state"], "UNKNOWN_OUTCOME")
        with self.assertRaises(BlindRetryRejected):
            engine.send("d-2", rx, actor=SENDER)
        self.assertEqual(engine.reconcile("d-2", rx, actor=SENDER)["remote"], "NOT_FOUND")
        rx.mode = "ack"
        self.assertEqual(engine.retry("d-2", rx, actor=SENDER)["state"], "ACKED")
        self.assertEqual(engine.record("d-2")["idempotency_key"], "k-2")
        self.assertEqual(rx.sends, 3)

    def test_chunk_faults(self):
        data = bytes(range(50))
        manifest = chunk_manifest(data, 8)
        pieces = split_chunks(data, 8)
        good = [(i, p, hashlib.sha256(p).hexdigest()) for i, p in enumerate(pieces)]
        buf = ChunkBuffer(manifest)
        for item in reversed(good):
            buf.add(*item)
        self.assertEqual(buf.add(*good[0]), "DUPLICATE")
        self.assertEqual(buf.assemble(), data)
        tampered = ChunkBuffer(manifest)
        with self.assertRaises(IntegrityError):
            tampered.add(1, b"tampered", good[1][2])
        missing = ChunkBuffer(manifest)
        for item in good[:-1]:
            missing.add(*item)
        with self.assertRaises(IntegrityError):
            missing.assemble()

    def test_crash_restart_recovers_state_and_audit_chain(self):
        engine = self.engine(crash_at="after_transport")
        rx = Receiver()
        self.stage(engine, "d-1", "k-1", "synthetic crash")
        with self.assertRaises(Crash):
            engine.send("d-1", rx, actor=SENDER)
        restarted = self.engine()
        self.assertEqual(restarted.recover(), ["d-1"])
        self.assertEqual(restarted.status("d-1"), "UNKNOWN_OUTCOME")
        with self.assertRaises(BlindRetryRejected):
            restarted.send("d-1", rx, actor=SENDER)
        self.assertEqual(restarted.reconcile("d-1", rx, actor=SENDER)["state"], "ACKED")
        self.assertEqual(rx.sends, 1)
        records = restarted.audit_log.records()
        self.assertIn("RECOVERY", [r["data"]["event"] for r in records])
        self.assertEqual([r["seq"] for r in records], list(range(1, len(records) + 1)))

    def test_multi_endpoint_offline_resume_and_conflict_isolation(self):
        hub = A.SimulatedHub()
        desktop = A.SimulatedEndpointAdapter(os.path.join(self.root, "desktop-1"),
                                             profile("desktop-1", A.EndpointType.DESKTOP), hub)
        laptop = A.SimulatedEndpointAdapter(os.path.join(self.root, "laptop-1"),
                                            profile("laptop-1", A.EndpointType.LAPTOP), hub)
        desktop.set_online(False)
        laptop.set_online(False)
        desktop.enqueue(idempotency_key="d-1", scope="scope-one", resource="tasks/shared", payload=b"desktop",
                        expected_revision=0)
        laptop.enqueue(idempotency_key="l-1", scope="scope-one", resource="tasks/shared", payload=b"laptop",
                       expected_revision=0)
        laptop.enqueue(idempotency_key="l-2", scope="scope-one", resource="notes/free", payload=b"free",
                       expected_revision=0)
        self.assertEqual(desktop.sync()["status"], "OFFLINE")
        desktop.set_online(True)
        laptop.set_online(True)
        self.assertEqual(desktop.sync()["processed"][-1]["status"], "ACKED")
        result = laptop.sync()
        self.assertEqual([p["status"] for p in result["processed"]], ["QUARANTINED", "ACKED"])
        self.assertEqual(hub.snapshot("tasks/shared")["payload"], b"desktop".hex())
        self.assertEqual(hub.snapshot("notes/free")["payload"], b"free".hex())
        self.assertEqual([q["reason"] for q in laptop.quarantine()], ["VERSION_FORK"])

    def test_halt_survives_restart_blocks_and_precheck_holds_resume(self):
        delivery_dir = os.path.join(self.root, "delivery")
        engine = self.engine()
        endpoint_dir = os.path.join(self.root, "desktop-1")
        hub = A.SimulatedHub()
        adapter = A.SimulatedEndpointAdapter(endpoint_dir, profile("desktop-1", A.EndpointType.DESKTOP), hub)
        panel_dir = os.path.join(self.root, "panel")
        sources = {"delivery_dir": delivery_dir, "endpoints": {"desktop-1": endpoint_dir}}
        operators = {"op": ["halt", "resume"]}
        panel = P.ControlPanel(panel_dir, operators=operators, sources=sources)
        rx = Receiver()
        self.stage(engine, "d-1", "k-1", "synthetic halted")
        rx.mode = "timeout"
        engine.send("d-1", rx, actor=SENDER)
        adapter.enqueue(idempotency_key="a-1", scope="scope-one", resource="tasks/a", payload=b"one",
                        expected_revision=0)
        adapter.sync()
        adapter.enqueue(idempotency_key="a-2", scope="scope-one", resource="tasks/a", payload=b"two",
                        expected_revision=0)
        adapter.sync()
        panel.halt(operator="op", reason="fault drill")
        restarted = P.ControlPanel(panel_dir, operators=operators, sources=sources)
        self.assertEqual(restarted.mode(), "HALTED")
        with self.assertRaises(P.PanelError):
            restarted.guarded_sync(adapter)
        with self.assertRaises(P.Denied):
            restarted.resume(operator="intruder", reason="no")
        blocked = restarted.resume(operator="op", reason="resume", acknowledge_anomalies=True)
        self.assertEqual(blocked["status"], "PRECHECK_BLOCKED")
        self.assertEqual(blocked["precheck"]["reconcile_required"], ["d-1"])
        rx.mode = "ack"
        engine.reconcile("d-1", rx, actor=SENDER)
        blocked = restarted.resume(operator="op", reason="resume")
        self.assertEqual(blocked["status"], "PRECHECK_BLOCKED")
        self.assertEqual(len(blocked["precheck"]["quarantined"]), 1)
        self.assertEqual(restarted.resume(operator="op", reason="resume", acknowledge_anomalies=True)["mode"],
                         "RUNNING")
        self.assertEqual(len(adapter.quarantine()), 1)
        self.assertTrue(restarted.verify_audit())

    # --- upgrade and rollback
    def state_dir(self):
        state = os.path.join(self.root, "state")
        for rel, data in (("intake/tier-000001.jsonl", b"intake\n"), ("delivery/wal.jsonl", b"wal\n"),
                          ("endpoint/endpoint.json", b"{}"), ("endpoint/quarantine.jsonl", b"q\n"),
                          ("panel/panel.json", b"{\"mode\":\"RUNNING\"}"), ("audit.jsonl", b"audit\n")):
            path = os.path.join(state, rel)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            Path(path).write_bytes(data)
        manager = U.StateManager(state)
        manager.set_version(1)
        return state, manager

    def test_snapshot_manifest_upgrade_and_manual_rollback(self):
        state, manager = self.state_dir()
        before = tree(state)
        manifest = manager.snapshot("base")
        self.assertEqual({e["path"] for e in manifest["files"]}, set(before))
        for entry in manifest["files"]:
            self.assertEqual((entry["size"], entry["sha256"]), before[entry["path"]])

        def migrate(root):
            Path(root, "delivery/wal.jsonl").write_bytes(b"wal v2\n")
            Path(root, "delivery/new-index.json").write_bytes(b"{}")
        result = manager.upgrade(2, [migrate])
        self.assertEqual(result["status"], "UPGRADED")
        self.assertEqual(manager.version(), 2)
        with self.assertRaises(U.UpgradeError):
            manager.upgrade(2, [])
        with self.assertRaises(U.UpgradeError):
            manager.upgrade(1, [])
        rolled = manager.rollback("base", operator="operator-a", reason="manual rollback drill")
        self.assertEqual(rolled["status"], "ROLLED_BACK")
        self.assertEqual(tree(state), before)
        self.assertEqual(manager.version(), 1)
        self.assertIn("ROLLBACK", [a["event"] for a in manager.audit()])

    def test_upgrade_failure_rolls_back_and_tampered_snapshot_is_refused(self):
        state, manager = self.state_dir()
        before = tree(state)

        def first(root):
            Path(root, "intake/tier-000001.jsonl").write_bytes(b"changed\n")

        def failing(root):
            Path(root, "endpoint/endpoint.json").write_bytes(b"{\"broken\":true}")
            os.remove(os.path.join(root, "panel/panel.json"))
            raise RuntimeError("synthetic migration failure")
        result = manager.upgrade(2, [first, failing])
        self.assertEqual(result["status"], "ROLLED_BACK")
        self.assertEqual(result["error"], "RuntimeError")
        self.assertEqual(tree(state), before)
        self.assertEqual(manager.version(), 1)

        manager.snapshot("manual")
        Path(state, "delivery/wal.jsonl").write_bytes(b"later change\n")
        current = tree(state)
        snap_file = Path(state, "snapshots", "manual", "files", "delivery", "wal.jsonl")
        snap_file.write_bytes(b"tampered\n")
        with self.assertRaises(U.SnapshotInvalid):
            manager.rollback("manual", operator="operator-a", reason="tamper drill")
        self.assertEqual(tree(state), current)
        with self.assertRaises(U.SnapshotInvalid):
            manager.rollback("missing", operator="operator-a", reason="missing drill")
        self.assertEqual(tree(state), current)
        events = [a["event"] for a in manager.audit()]
        self.assertIn("UPGRADE_ROLLED_BACK", events)
        self.assertEqual(events.count("ROLLBACK_REFUSED"), 2)


if __name__ == "__main__":
    unittest.main()
