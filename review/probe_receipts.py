"""Independent synthetic receipt checks."""
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock
import sys, json
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from orchestrator.delivery import DeliveryEngine
from orchestrator.adapters import SimulatedHub

with TemporaryDirectory() as d:
    rules={"s":{"roles":["r"],"recipients":["t"],"scopes":["c"],"actions":["stage","send"]}}
    engine=DeliveryEngine(d,rules)
    engine.stage(delivery_id="d-2",idempotency_key="k-2",sender="s",recipient="t",role="r",scope="c",text="synthetic")
    def reply(env):
        ack={k:env[k] for k in ("delivery_id","idempotency_key","payload_hash","recipient","scope")}
        return {"status":"ACKED","ack":dict(ack,kind="ACK",status="REJECTED")}
    transport=Mock()
    transport.send.side_effect=reply
    print("conflicting receipt",engine.send("d-2",transport,actor="s")["state"])

hub=SimulatedHub()
envelope=dict(delivery_id="d-3", idempotency_key="k-3",payload_hash="a"*64,
              recipient="t",scope="c",text=json.dumps({"resource":"tasks/a","expected_revision":4}).encode())
print("conflict replay",hub.send(envelope)["status"],hub.send(envelope)["status"],"applied",len(hub.applied))
