"""Regression tests for unified persistent global halt across all entry points."""
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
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



    def test_pre_transport_barrier_blocks_toctou_race_on_send_and_retry(self):
        engine = D.DeliveryEngine(os.path.join(self.root, "delivery_barrier"), RULES)
        engine.stage(delivery_id="d-race", idempotency_key="k-race", sender="s", recipient="t",
                     role="r", scope="c", text="barrier")
        tx = Mock()
        tx.send.side_effect = lambda env: {
            "status": "ACKED",
            "ack": {"kind": "ACK", "status": "ACKED", "delivery_id": env["delivery_id"],
                    "idempotency_key": env["idempotency_key"], "payload_hash": env["payload_hash"],
                    "recipient": env["recipient"], "scope": env["scope"]},
        }
        reached = threading.Event()
        release = threading.Event()
        orig_crash = engine._crash

        def pause_before_transport(point):
            if point == "after_sending":
                reached.set()
                release.wait(timeout=5)
            return orig_crash(point)

        engine._crash = pause_before_transport
        caught = []

        def worker():
            try:
                engine.send("d-race", tx, actor="s")
            except Exception as exc:
                caught.append(exc)

        t = threading.Thread(target=worker)
        t.start()
        self.assertTrue(reached.wait(timeout=5))
        halt_res = self.panel.halt(operator="op", reason="barrier-race")
        self.assertEqual(halt_res["mode"], "HALTED")
        self.assertEqual(halt_res["in_flight_count"], 0)
        self.assertEqual(tx.send.call_count, 0)
        release.set()
        t.join(timeout=5)
        self.assertEqual(tx.send.call_count, 0)
        self.assertEqual(len(caught), 1)
        self.assertIsInstance(caught[0], D.DeliveryHalted)
        self.assertEqual(engine.status("d-race"), "STAGED")
        self.assertEqual(engine.record("d-race")["attempts"], 0)

        # Retry path is also blocked by the barrier after a prior NOT_FOUND reconciliation
        self.panel.resume(operator="op", reason="setup-retry")
        engine._crash = orig_crash
        failing_tx = Mock()
        failing_tx.send.side_effect = TimeoutError("simulated timeout")
        self.assertEqual(engine.send("d-race", failing_tx, actor="s")["state"], "UNKNOWN_OUTCOME")
        rec_tx = Mock()
        rec_tx.reconcile.return_value = {"status": "NOT_FOUND", "idempotency_key": "k-race"}
        self.assertEqual(engine.reconcile("d-race", rec_tx, actor="s")["state"], "STAGED")

        reached.clear()
        release.clear()
        caught.clear()
        engine._crash = pause_before_transport
        retry_tx = Mock()

        def retry_worker():
            try:
                engine.retry("d-race", retry_tx, actor="s")
            except Exception as exc:
                caught.append(exc)

        t2 = threading.Thread(target=retry_worker)
        t2.start()
        self.assertTrue(reached.wait(timeout=5))
        halt_res2 = self.panel.halt(operator="op", reason="retry-barrier-race")
        self.assertEqual(halt_res2["mode"], "HALTED")
        self.assertEqual(retry_tx.send.call_count, 0)
        release.set()
        t2.join(timeout=5)
        self.assertEqual(retry_tx.send.call_count, 0)
        self.assertEqual(len(caught), 1)
        self.assertIsInstance(caught[0], D.DeliveryHalted)

    def test_deep_subdirectory_cannot_escape_registered_control_domain(self):
        self.panel.halt(operator="op", reason="deep-domain-halt")
        deep_delivery = os.path.join(self.root, "l1", "l2", "l3", "l4", "delivery")
        engine = D.DeliveryEngine(deep_delivery, RULES)
        engine.stage(delivery_id="d-deep", idempotency_key="k-deep", sender="s", recipient="t",
                     role="r", scope="c", text="deep")
        tx = Mock()
        with self.assertRaises(D.DeliveryHalted):
            engine.send("d-deep", tx, actor="s")
        self.assertEqual(tx.send.call_count, 0)

        deep_adapter_dir = os.path.join(self.root, "l1", "l2", "l3", "l4", "adapter")
        hub = A.SimulatedHub()
        adapter = A.SimulatedEndpointAdapter(deep_adapter_dir, make_profile(), hub)
        adapter.enqueue(idempotency_key="a-deep", scope="scope-one", resource="tasks/a",
                        payload=b"deep", expected_revision=0)
        with self.assertRaises(A.AdapterHalted):
            adapter.sync()
        self.assertEqual(hub.snapshot("tasks/a"), {"revision": 0, "etag": None, "payload": None})

        deep_db_dir = os.path.join(self.root, "l1", "l2", "l3", "l4", "queue")
        os.makedirs(deep_db_dir, exist_ok=True)
        q = v1.Queue(os.path.join(deep_db_dir, "queue.sqlite"))
        cfg = {
            "stop": False,
            "tasks": [{"id": "t-deep", "repository": "example/alpha", "kind": "research",
                       "authorization": "v1", "priority": 1, "units": 1}],
            "authorizations": {"t-deep": "v1"},
            "budget": {"remaining": 5, "reserve": 1, "window": "fixture"},
        }
        q.add([v1.Task(**t) for t in cfg["tasks"]], cfg)
        self.assertEqual(q.claim(cfg)["status"], "BLOCKED")

    def test_in_flight_call_at_halt_is_honestly_reported_and_audited(self):
        engine = D.DeliveryEngine(os.path.join(self.root, "delivery_inflight"), RULES)
        engine.stage(delivery_id="d-fly", idempotency_key="k-fly", sender="s", recipient="t",
                     role="r", scope="c", text="inflight")
        entered = threading.Event()
        finish = threading.Event()
        tx = Mock()

        def slow_send(env):
            entered.set()
            finish.wait(timeout=5)
            return {
                "status": "ACKED",
                "ack": {"kind": "ACK", "status": "ACKED", "delivery_id": env["delivery_id"],
                        "idempotency_key": env["idempotency_key"], "payload_hash": env["payload_hash"],
                        "recipient": env["recipient"], "scope": env["scope"]},
            }

        tx.send.side_effect = slow_send
        results = []
        t = threading.Thread(target=lambda: results.append(engine.send("d-fly", tx, actor="s")))
        t.start()
        self.assertTrue(entered.wait(timeout=5))
        halt_res = self.panel.halt(operator="op", reason="inflight-check")
        self.assertEqual(halt_res["mode"], "HALTED")
        self.assertEqual(halt_res["in_flight_count"], 1)
        self.assertEqual(len(halt_res["in_flight"]), 1)
        self.assertEqual(halt_res["in_flight"][0]["target"], "d-fly")
        finish.set()
        t.join(timeout=5)
        self.assertEqual(tx.send.call_count, 1)
        self.assertEqual(results[0]["state"], "ACKED")
        delivery_events = [r["data"].get("event") for r in engine.audit_log.records()]
        self.assertIn("IN_FLIGHT_AT_HALT", delivery_events)
        panel_halt_audits = [e for e in self.panel.audit() if e.get("event") == "HALT"]
        self.assertEqual(panel_halt_audits[-1]["in_flight_count"], 1)

    def test_cross_process_concurrent_halt_has_zero_new_calls_after_halt_and_survives_restart(self):
        repo_root = str(Path(__file__).resolve().parents[1])
        panel_dir = os.path.join(self.root, "panel")
        counter_path = os.path.join(self.root, "calls.log")
        worker_py = os.path.join(self.root, "worker_proc.py")
        with open(worker_py, "w", encoding="utf-8") as fh:
            fh.write(
                "import json, sys, time\n"
                "from orchestrator.delivery import DeliveryEngine, DeliveryHalted\n"
                "eng_dir, counter_path, wid, rules_json = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]\n"
                "eng = DeliveryEngine(eng_dir, json.loads(rules_json))\n"
                "class Tx:\n"
                "    def send(self, env):\n"
                "        with open(counter_path, 'a', encoding='utf-8') as f:\n"
                "            f.write(wid + ':' + env['delivery_id'] + '\\n')\n"
                "            f.flush()\n"
                "        return {'status': 'ACKED', 'ack': {'kind': 'ACK', 'status': 'ACKED', 'delivery_id': env['delivery_id'], 'idempotency_key': env['idempotency_key'], 'payload_hash': env['payload_hash'], 'recipient': env['recipient'], 'scope': env['scope']}}\n"
                "tx = Tx()\n"
                "blocked = 0\n"
                "for i in range(40):\n"
                "    did = f'{wid}-{i}'\n"
                "    eng.stage(delivery_id=did, idempotency_key='k-' + did, sender='s', recipient='t', role='r', scope='c', text='x')\n"
                "    try:\n"
                "        eng.send(did, tx, actor='s')\n"
                "    except DeliveryHalted:\n"
                "        blocked += 1\n"
                "    time.sleep(0.005)\n"
                "print('BLOCKED=' + str(blocked))\n"
            )

        rules_json = json.dumps(RULES)
        sub_env = dict(os.environ, PYTHONPATH=repo_root)
        procs = []
        for idx in range(3):
            eng_dir = os.path.join(self.root, "workers", "deep", f"w{idx}", "delivery")
            procs.append(subprocess.Popen(
                [sys.executable, "-B", worker_py, eng_dir, counter_path, f"w{idx}", rules_json],
                cwd=repo_root, env=sub_env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            ))

        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if os.path.isfile(counter_path) and os.path.getsize(counter_path) > 0:
                break
            time.sleep(0.01)

        halt_py = os.path.join(self.root, "halt_proc.py")
        with open(halt_py, "w", encoding="utf-8") as fh:
            fh.write(
                "import json, sys\n"
                "from orchestrator.control_panel import ControlPanel\n"
                "p = ControlPanel(sys.argv[1], operators={'op': ['halt', 'resume']})\n"
                "print(json.dumps(p.halt(operator='op', reason='concurrent-proc-halt')))\n"
            )
        halt_proc = subprocess.run(
            [sys.executable, "-B", halt_py, panel_dir],
            cwd=repo_root, env=sub_env, capture_output=True, text=True, check=True,
        )
        halt_res = json.loads(halt_proc.stdout.strip())
        self.assertEqual(halt_res["mode"], "HALTED")
        in_flight_at_halt = halt_res["in_flight_count"]
        count_at_halt = 0
        if os.path.isfile(counter_path):
            with open(counter_path, "r", encoding="utf-8") as fh:
                count_at_halt = sum(1 for _ in fh)

        total_blocked = 0
        for proc in procs:
            out, err = proc.communicate(timeout=20)
            self.assertEqual(proc.returncode, 0, msg=err)
            for line in out.splitlines():
                if line.startswith("BLOCKED="):
                    total_blocked += int(line.split("=", 1)[1])

        count_after_exit = 0
        if os.path.isfile(counter_path):
            with open(counter_path, "r", encoding="utf-8") as fh:
                count_after_exit = sum(1 for _ in fh)

        self.assertLessEqual(count_after_exit - count_at_halt, in_flight_at_halt)
        self.assertGreater(total_blocked, 0)

        restart_py = os.path.join(self.root, "restart_proc.py")
        with open(restart_py, "w", encoding="utf-8") as fh:
            fh.write(
                "import json, sys\n"
                "from unittest.mock import Mock\n"
                "from orchestrator.control_panel import ControlPanel\n"
                "from orchestrator.delivery import DeliveryEngine, DeliveryHalted\n"
                "p = ControlPanel(sys.argv[1], operators={'op': ['halt', 'resume']})\n"
                "assert p.mode() == 'HALTED'\n"
                "eng = DeliveryEngine(sys.argv[2], json.loads(sys.argv[3]))\n"
                "eng.stage(delivery_id='d-restart', idempotency_key='k-restart', sender='s', recipient='t', role='r', scope='c', text='r')\n"
                "tx = Mock()\n"
                "try:\n"
                "    eng.send('d-restart', tx, actor='s')\n"
                "    sys.exit(2)\n"
                "except DeliveryHalted:\n"
                "    assert tx.send.call_count == 0\n"
                "    print('RESTART_HALTED_OK')\n"
            )
        r_proc = subprocess.run(
            [sys.executable, "-B", restart_py, panel_dir,
             os.path.join(self.root, "workers", "deep", "w0", "delivery"), rules_json],
            cwd=repo_root, env=sub_env, capture_output=True, text=True, check=True,
        )
        self.assertIn("RESTART_HALTED_OK", r_proc.stdout)


if __name__ == "__main__":
    unittest.main()
