"""Regression tests for unified persistent global halt across all entry points."""
import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import Mock

sys.dont_write_bytecode = True
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from orchestrator import adapters as A  # noqa: E402
from orchestrator import control_panel as P  # noqa: E402
from orchestrator import delivery as D  # noqa: E402
from orchestrator import halt as H  # noqa: E402
from orchestrator import v1  # noqa: E402
from orchestrator import v1_bridge  # noqa: E402

RULES = {"s": {"roles": ["r"], "recipients": ["t"], "scopes": ["c"],
               "actions": ["stage", "send", "retry", "reconcile"]}}


def make_profile(endpoint_id="desktop-1"):
    return A.EndpointProfile(
        endpoint_id=endpoint_id, endpoint_type=A.EndpointType.DESKTOP,
        capabilities=(A.AdapterCapability("read", True), A.AdapterCapability("write", False)),
        scopes=("scope-one",), actions=("read", "write"), resource_prefixes=("tasks/",),
        max_payload_bytes=4096,
    )


class GlobalHaltTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = self.tmp.name
        self.panel = P.ControlPanel(os.path.join(self.root, "panel"), operators={"op": ["halt", "resume"]})

    def tearDown(self):
        self.tmp.cleanup()

    def test_direct_delivery_send_and_retry_blocked_while_reconcile_allowed(self):
        engine = D.DeliveryEngine(os.path.join(self.root, "engine"), RULES)
        engine.stage(delivery_id="d-1", idempotency_key="k-1", sender="s", recipient="t",
                     role="r", scope="c", text="synthetic")
        engine.stage(delivery_id="d-2", idempotency_key="k-2", sender="s", recipient="t",
                     role="r", scope="c", text="synthetic-2")
        timeout_tx = Mock()
        timeout_tx.send.side_effect = TimeoutError("timeout")
        self.assertEqual(engine.send("d-2", timeout_tx, actor="s")["state"], "UNKNOWN_OUTCOME")

        self.panel.halt(operator="op", reason="global stop")

        tx = Mock()
        with self.assertRaises(D.DeliveryHalted):
            engine.send("d-1", tx, actor="s")
        self.assertEqual(tx.send.call_count, 0)
        self.assertEqual(engine.status("d-1"), "STAGED")

        # Reconciliation and read-only status remain allowed while halted
        rx = Mock()
        rx.reconcile.return_value = {"status": "NOT_FOUND", "idempotency_key": "k-2"}
        self.assertEqual(engine.reconcile("d-2", rx, actor="s")["state"], "STAGED")
        # But retry is still blocked while halted
        with self.assertRaises(D.DeliveryHalted):
            engine.retry("d-2", tx, actor="s")
        self.assertEqual(tx.send.call_count, 0)
        self.assertIn("BLOCKED_BY_HALT", [a["event"] for a in engine.audit()])

        # After resume, direct send works again
        self.assertEqual(self.panel.resume(operator="op", reason="all clear")["mode"], "RUNNING")
        tx.send.side_effect = lambda env: {"status": "ACKED", "ack": {
            "kind": "ACK", "status": "ACKED", "delivery_id": env["delivery_id"],
            "idempotency_key": env["idempotency_key"], "payload_hash": env["payload_hash"],
            "recipient": env["recipient"], "scope": env["scope"]}}
        self.assertEqual(engine.send("d-1", tx, actor="s")["state"], "ACKED")
        self.assertEqual(tx.send.call_count, 1)

    def test_direct_adapter_sync_blocked_while_reads_allowed(self):
        hub = A.SimulatedHub()
        adapter = A.SimulatedEndpointAdapter(os.path.join(self.root, "desktop-1"), make_profile(), hub)
        adapter.enqueue(idempotency_key="a-1", scope="scope-one", resource="tasks/a",
                        payload=b"hello", expected_revision=0)
        self.panel.halt(operator="op", reason="stop endpoints")
        with self.assertRaises(A.AdapterHalted):
            adapter.sync()
        self.assertEqual(hub.send_calls, 0)
        self.assertIn("BLOCKED_BY_HALT", [a["event"] for a in adapter.audit()])
        # Read-only inspection remains allowed
        self.assertEqual(adapter.read("tasks/a", scope="scope-one")["revision"], 0)
        self.assertTrue(adapter.heartbeat()["online"])

    def test_v1_queue_bridge_and_cli_respect_global_halt(self):
        db_path = Path(self.root, "queue.sqlite")
        cfg_path = Path(self.root, "policy.json")
        config = {
            "stop": False,
            "tasks": [{"id": "t-1", "repository": "example/alpha", "kind": "research",
                       "authorization": "v1", "priority": 1, "units": 1}],
            "authorizations": {"t-1": "v1"},
            "budget": {"remaining": 5, "reserve": 1, "window": "fixture"},
        }
        cfg_path.write_text(json.dumps(config))
        queue = v1.Queue(db_path)
        queue.add([v1.Task(**config["tasks"][0])], config)

        self.panel.halt(operator="op", reason="stop v1")
        self.assertEqual(queue.claim(config), {"status": "BLOCKED", "reason": "stopped"})
        self.assertEqual(v1_bridge.operate(queue, config, "/v1/next", {}, worker="codex"),
                         {"status": "BLOCKED", "reason": "stopped"})
        # Read-only status remains allowed
        self.assertEqual(queue.status(), {"t-1": "READY"})

        # CLI claim in a separate subprocess also observes the persisted global halt
        repo_root = str(Path(__file__).resolve().parents[1])
        proc = subprocess.run(
            [sys.executable, "-B", "-m", "orchestrator.v1", "--db", str(db_path), "--config", str(cfg_path), "claim"],
            cwd=repo_root, capture_output=True, text=True, check=True,
        )
        self.assertEqual(json.loads(proc.stdout), {"status": "BLOCKED", "reason": "stopped"})

    def test_cross_process_halt_and_restart_persistence(self):
        engine_dir = os.path.join(self.root, "engine")
        engine = D.DeliveryEngine(engine_dir, RULES)
        engine.stage(delivery_id="d-x", idempotency_key="k-x", sender="s", recipient="t",
                     role="r", scope="c", text="cross-proc")
        self.panel.halt(operator="op", reason="cross-process stop")

        repo_root = str(Path(__file__).resolve().parents[1])
        script = (
            "import sys; from unittest.mock import Mock; "
            "from orchestrator.delivery import DeliveryEngine, DeliveryHalted; "
            f"rules = {RULES!r}; "
            f"eng = DeliveryEngine({engine_dir!r}, rules); "
            "tx = Mock()\n"
            "try:\n"
            "  eng.send('d-x', tx, actor='s')\n"
            "  sys.exit(2)\n"
            "except DeliveryHalted:\n"
            "  assert tx.send.call_count == 0\n"
            "  print('HALTED_IN_SUBPROCESS')"
        )
        proc = subprocess.run([sys.executable, "-B", "-c", script], cwd=repo_root,
                              capture_output=True, text=True, check=True)
        self.assertIn("HALTED_IN_SUBPROCESS", proc.stdout)
        # Restarted panel still reports HALTED
        self.assertEqual(P.ControlPanel(os.path.join(self.root, "panel"), operators={"op": ["halt", "resume"]}).mode(),
                         "HALTED")

    def test_concurrent_halt_reads_and_writes_stay_consistent(self):
        halt_file = os.path.join(self.root, "shared_halt.json")
        H.write_halt_state(halt_file, {"mode": "RUNNING", "reason": None, "operator": None, "generation": 0})
        errors = []

        def writer():
            try:
                for i in range(1, 25):
                    mode = "HALTED" if i % 2 else "RUNNING"
                    H.write_halt_state(halt_file, {"mode": mode, "reason": "r", "operator": "op", "generation": i})
            except Exception as exc:
                errors.append(exc)

        def reader():
            try:
                for _ in range(40):
                    st = H.read_halt_state(halt_file)
                    assert st is not None and st["mode"] in H.MODES
            except Exception as exc:
                errors.append(exc)

        threads = [threading.Thread(target=writer), threading.Thread(target=reader), threading.Thread(target=reader)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        self.assertEqual(H.read_halt_state(halt_file)["generation"], 24)


if __name__ == "__main__":
    unittest.main()
