"""Independent offline observations, not production acceptance tests."""
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock
import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from orchestrator.upgrade_rollback import StateManager
from orchestrator.control_panel import ControlPanel, PanelError
from orchestrator.delivery import DeliveryEngine

def migrate(state):
    f = Path(state)/"queue"
    f.unlink()
    f.mkdir()
    (f/"pending").write_bytes(b"v2")
    raise RuntimeError("synthetic migration failure")

with TemporaryDirectory() as d:
    manager = StateManager(d)
    manager.set_version(1)
    q = Path(d)/"queue"
    q.write_bytes(b"original")
    try:
        print("rollback", manager.upgrade(2, [migrate]))
    except OSError as e:
        print("rollback", type(e).__name__)
    print("original restored", q.is_file() and q.read_bytes()==b"original")

with TemporaryDirectory() as d:
    panel=ControlPanel(d+"/panel",operators={"op":["halt","resume"]})
    rules={"s":{"roles":["r"],"recipients":["t"],"scopes":["c"],"actions":["stage","send","retry","reconcile"]}}
    engine=DeliveryEngine(d+"/engine",rules)
    engine.stage(delivery_id="d-1",idempotency_key="k-1",sender="s",recipient="t",role="r",scope="c",text="synthetic")
    transport=Mock()
    transport.send.side_effect=TimeoutError
    panel.halt(operator="op",reason="test")
    try:
        panel.guarded_send(engine,"d-1",transport,actor="s")
    except PanelError:
        print("halted guarded calls",transport.send.call_count)
    print("direct during halt",engine.send("d-1",transport,actor="s")["state"],transport.send.call_count)
    receiver=Mock()
    receiver.reconcile.return_value={"status":"NOT_FOUND","idempotency_key":"k-other","delivery_id":"d-other"}
    print("mismatched negative",engine.reconcile("d-1",receiver,actor="s")["state"])
    try:
        engine.retry("d-1",transport,actor="s")
    except Exception as exc:
        print("retry refused",type(exc).__name__)
    print("total simulated sends",transport.send.call_count)
