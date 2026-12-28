"""Self-contained offline reproduction and verification script for P12 hardening invariants.

Covers:
  1. Global halt concurrency barrier (TOCTOU elimination, deep-directory domain binding,
     honest in-flight reporting and IN_FLIGHT_AT_HALT audit).
  2. NOT_FOUND contradiction rejection (conflict/ACK) and one-time negative receipt
     consumption (stale round-1 NOT_FOUND replay cannot unlock a 3rd send).
  3. ACKED + conflict rejection across sync send, reconcile, and record_ack, plus
     SimulatedHub 5x conflict replay and 5x valid replay idempotency.
  4. StateManager after_stage and repeated-interruption automatic recovery without manual rollback.

Uses only temporary directories and synthetic transports. Zero network access.
"""
from __future__ import annotations

import json
import os
import sys
import tempfile
import threading
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from orchestrator.adapters import SimulatedHub
from orchestrator.control_panel import ControlPanel
from orchestrator.delivery import (
    BlindRetryRejected,
    Conflict,
    DeliveryEngine,
    DeliveryHalted,
    sha256,
)
from orchestrator.upgrade_rollback import RestoreInterrupted, StateManager

POLICY = {
    "s": {"roles": ["r"], "recipients": ["t"], "scopes": ["c"],
          "actions": ["stage", "send", "retry", "reconcile"]},
    "t": {"roles": ["r"], "recipients": ["s"], "scopes": ["c"],
          "actions": ["ack"]},
}


class _TimeoutTx:
    def send(self, env):
        raise TimeoutError("simulated timeout")


class _AckTx:
    def __init__(self, on_send=None, conflict_mode=None):
        self.calls = 0
        self.on_send = on_send
        self.conflict_mode = conflict_mode

    def send(self, env):
        self.calls += 1
        if self.on_send:
            self.on_send(env)
        ack = {
            "kind": "ACK", "status": "ACKED",
            "delivery_id": env["delivery_id"], "idempotency_key": env["idempotency_key"],
            "payload_hash": env["payload_hash"], "recipient": env["recipient"], "scope": env["scope"],
        }
        if self.conflict_mode == "inner":
            ack["conflict"] = "INNER_CONFLICT"
        resp = {"status": "ACKED", "ack": ack}
        if self.conflict_mode == "outer":
            resp["conflict"] = "OUTER_CONFLICT"
        return resp


class _Rx:
    def __init__(self, answer):
        self.answer = answer

    def reconcile(self, key):
        return self.answer


def check_item1_halt_barrier():
    # A: TOCTOU race blocked before transport
    with tempfile.TemporaryDirectory() as root:
        panel = ControlPanel(os.path.join(root, "panel"), operators={"op": ["halt", "resume"]})
        eng = DeliveryEngine(os.path.join(root, "delivery"), POLICY)
        eng.stage(delivery_id="d-race", idempotency_key="k-race", sender="s", recipient="t",
                  role="r", scope="c", text="race")
        tx = _AckTx()
        reached = threading.Event()
        release = threading.Event()
        orig_crash = eng._crash

        def hook(point):
            if point == "after_sending":
                reached.set()
                release.wait(timeout=5)
            return orig_crash(point)

        eng._crash = hook
        errs = []

        def run():
            try:
                eng.send("d-race", tx, actor="s")
            except Exception as exc:
                errs.append(exc)

        th = threading.Thread(target=run)
        th.start()
        assert reached.wait(timeout=5)
        h = panel.halt(operator="op", reason="race")
        assert h["mode"] == "HALTED" and h["in_flight_count"] == 0 and tx.calls == 0
        release.set()
        th.join(timeout=5)
        assert tx.calls == 0 and len(errs) == 1 and isinstance(errs[0], DeliveryHalted)

    # B: Deep subdirectory bound to registered domain
    with tempfile.TemporaryDirectory() as root:
        panel = ControlPanel(os.path.join(root, "panel"), operators={"op": ["halt", "resume"]})
        panel.halt(operator="op", reason="deep")
        deep = DeliveryEngine(os.path.join(root, "a", "b", "c", "d", "delivery"), POLICY)
        deep.stage(delivery_id="d-deep", idempotency_key="k-deep", sender="s", recipient="t",
                   role="r", scope="c", text="deep")
        tx = _AckTx()
        try:
            deep.send("d-deep", tx, actor="s")
            raise AssertionError("deep directory escaped halt")
        except DeliveryHalted:
            assert tx.calls == 0

    # C: In-flight honest accounting
    with tempfile.TemporaryDirectory() as root:
        panel = ControlPanel(os.path.join(root, "panel"), operators={"op": ["halt", "resume"]})
        eng = DeliveryEngine(os.path.join(root, "delivery"), POLICY)
        eng.stage(delivery_id="d-fly", idempotency_key="k-fly", sender="s", recipient="t",
                  role="r", scope="c", text="fly")
        entered, finish = threading.Event(), threading.Event()
        tx = _AckTx(on_send=lambda _e: (entered.set(), finish.wait(timeout=5)))
        th = threading.Thread(target=lambda: eng.send("d-fly", tx, actor="s"))
        th.start()
        assert entered.wait(timeout=5)
        h = panel.halt(operator="op", reason="inflight")
        assert h["in_flight_count"] == 1
        finish.set()
        th.join(timeout=5)
        assert "IN_FLIGHT_AT_HALT" in [r["data"].get("event") for r in eng.audit_log.records()]
    print("ITEM1_HALT_BARRIER: OK")


def check_item2_not_found_rules():
    with tempfile.TemporaryDirectory() as root:
        eng = DeliveryEngine(os.path.join(root, "d2"), POLICY, max_attempts=3)
        eng.stage(delivery_id="d-1", idempotency_key="k-1", sender="s", recipient="t",
                  role="r", scope="c", text="hello")
        cur = eng.record("d-1")
        assert eng.send("d-1", _TimeoutTx(), actor="s")["state"] == "UNKNOWN_OUTCOME"

        for bad in [
            {"status": "NOT_FOUND", "idempotency_key": "k-1", "conflict": "HASH_MISMATCH"},
            {"status": "NOT_FOUND", "idempotency_key": "k-1",
             "ack": {"kind": "ACK", "status": "ACKED", "delivery_id": "d-1", "idempotency_key": "k-1",
                     "payload_hash": cur["payload_hash"], "recipient": "t", "scope": "c"}},
        ]:
            assert eng.reconcile("d-1", _Rx(bad), actor="s")["state"] == "UNKNOWN_OUTCOME"

        nf1 = {"status": "NOT_FOUND", "idempotency_key": "k-1", "attempt": 1, "receipt_id": "nf-1"}
        assert eng.reconcile("d-1", _Rx(nf1), actor="s")["state"] == "STAGED"
        assert eng.retry("d-1", _TimeoutTx(), actor="s")["state"] == "UNKNOWN_OUTCOME"
        # Replaying round-1 NOT_FOUND must NOT unlock 3rd send
        assert eng.reconcile("d-1", _Rx(nf1), actor="s")["state"] == "UNKNOWN_OUTCOME"
        try:
            eng.retry("d-1", _TimeoutTx(), actor="s")
            raise AssertionError("stale NOT_FOUND unlocked 3rd send")
        except BlindRetryRejected:
            pass
        # Fresh round-2 NOT_FOUND unlocks 3rd send
        nf2 = {"status": "NOT_FOUND", "idempotency_key": "k-1", "attempt": 2, "receipt_id": "nf-2"}
        assert eng.reconcile("d-1", _Rx(nf2), actor="s")["state"] == "STAGED"
        assert eng.retry("d-1", _AckTx(), actor="s")["state"] == "ACKED"
    print("ITEM2_NOT_FOUND_RULES: OK")


def check_item3_acked_conflict_and_hub_5x():
    with tempfile.TemporaryDirectory() as root:
        for mode in ("outer", "inner"):
            eng = DeliveryEngine(os.path.join(root, "sync_" + mode), POLICY)
            eng.stage(delivery_id="d-1", idempotency_key="k-1", sender="s", recipient="t",
                      role="r", scope="c", text="hello")
            assert eng.send("d-1", _AckTx(conflict_mode=mode), actor="s")["state"] == "UNKNOWN_OUTCOME"

        eng = DeliveryEngine(os.path.join(root, "rec_ack"), POLICY)
        eng.stage(delivery_id="d-1", idempotency_key="k-1", sender="s", recipient="t",
                  role="r", scope="c", text="hello")
        cur = eng.record("d-1")
        eng.send("d-1", _TimeoutTx(), actor="s")
        bad_rec = {
            "status": "ACKED", "conflict": "REV_MISMATCH",
            "delivery_id": "d-1", "idempotency_key": "k-1", "payload_hash": cur["payload_hash"],
            "ack": {"kind": "ACK", "status": "ACKED", "delivery_id": "d-1", "idempotency_key": "k-1",
                    "payload_hash": cur["payload_hash"], "recipient": "t", "scope": "c"},
        }
        assert eng.reconcile("d-1", _Rx(bad_rec), actor="s")["state"] == "UNKNOWN_OUTCOME"
        bad_ack = dict(bad_rec["ack"], conflict="ACK_CONFLICT")
        try:
            eng.record_ack("d-1", bad_ack, actor="t")
            raise AssertionError("record_ack accepted conflict")
        except Conflict:
            assert eng.status("d-1") == "UNKNOWN_OUTCOME"

    hub = SimulatedHub()
    def env(did, key, rev, data):
        cmd = {"endpoint_id": "ep-1", "resource": "tasks/x", "payload": data.hex(),
               "expected_revision": rev, "expected_etag": None, "attachments": []}
        body = json.dumps(cmd, sort_keys=True).encode()
        return {"delivery_id": did, "idempotency_key": key, "payload_hash": sha256(body),
                "recipient": "hub", "scope": "scope-one", "text": body}
    assert [hub.send(env("d-b", "k-b", 1, b"bad"))["status"] for _ in range(5)] == ["REJECTED"] * 5
    assert len(hub.applied) == 0
    assert [hub.send(env("d-g", "k-g", 0, b"ok"))["status"] for _ in range(5)] == ["ACKED"] * 5
    assert len(hub.applied) == 1
    print("ITEM3_ACKED_CONFLICT_AND_HUB_5X: OK")


def check_item4_after_stage_and_repeated_recovery():
    with tempfile.TemporaryDirectory() as root:
        state = os.path.join(root, "state")
        os.makedirs(state)
        Path(state, "queue").write_bytes(b"orig-q")
        base = StateManager(state)
        base.set_version(1)

        def fail_swap(s):
            q = Path(s, "queue")
            q.unlink()
            q.mkdir()
            (q / "half").write_bytes(b"corrupt")
            raise RuntimeError("boom")

        for cp in ("after_stage",):
            try:
                StateManager(state, crash_at=cp).upgrade(2, [fail_swap])
            except RestoreInterrupted:
                pass
            # Repeated interruption during recovery
            try:
                StateManager(state, crash_at="after_clear")
            except RestoreInterrupted:
                pass
            recovered = StateManager(state)
            assert not recovered.has_pending_restore()
            assert not os.path.exists(recovered.staging_dir)
            assert recovered.version() == 1
            assert Path(state, "queue").is_file() and Path(state, "queue").read_bytes() == b"orig-q"
    print("ITEM4_AFTER_STAGE_AUTO_RECOVERY: OK")


if __name__ == "__main__":
    check_item1_halt_barrier()
    check_item2_not_found_rules()
    check_item3_acked_conflict_and_hub_5x()
    check_item4_after_stage_and_repeated_recovery()
    print("ALL_HARDENING_CHECKS_PASSED")
