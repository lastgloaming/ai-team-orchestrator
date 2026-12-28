#!/usr/bin/env bash
# Offline package check: build a wheel, install it into a fresh virtual environment,
# import every module, confirm live switches are closed by default, and run a small
# offline self-check. No network access and no live transport.
set -euo pipefail
project=$(cd "$(dirname "$0")/.." && pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
py=${PYTHON:-python3}
mkdir -p "$scratch/src" "$scratch/wheels"
cp -r "$project/pyproject.toml" "$project/orchestrator" "$scratch/src/"
"$py" -m pip wheel -q --no-index --no-deps --no-build-isolation -w "$scratch/wheels" "$scratch/src" >/dev/null
wheel=$(ls "$scratch/wheels"/*.whl)
"$py" - "$wheel" <<'PY'
import sys, zipfile
names = set(zipfile.ZipFile(sys.argv[1]).namelist())
required = ["orchestrator/v1.py", "orchestrator/v1_bridge.py", "orchestrator/control_rc1.py",
            "orchestrator/control_ingest.py", "orchestrator/intake_view.py", "orchestrator/delivery.py",
            "orchestrator/adapters.py", "orchestrator/control_panel.py", "orchestrator/upgrade_rollback.py"]
missing = [n for n in required if n not in names]
if missing:
    raise SystemExit("wheel missing: " + ", ".join(missing))
print("wheel contains", len(required), "required modules")
PY
"$py" -m venv "$scratch/env"
"$scratch/env/bin/python" -m pip install -q --no-index --no-deps "$wheel"
cd "$scratch"
env -u ORCHESTRATOR_LIVE_APPROVED -u ORCHESTRATOR_P5_LIVE_APPROVED -u ORCHESTRATOR_P5_SCHEDULING_ENABLED \
  "$scratch/env/bin/python" - <<'PY'
import importlib, os, pkgutil, tempfile
import orchestrator
mods = sorted(m.name for m in pkgutil.iter_modules(orchestrator.__path__))
for name in mods:
    importlib.import_module("orchestrator." + name)
for required in ("v1", "v1_bridge", "control_rc1", "control_ingest", "intake_view", "delivery",
                 "adapters", "control_panel", "upgrade_rollback"):
    assert required in mods, required
for switch in ("ORCHESTRATOR_LIVE_APPROVED", "ORCHESTRATOR_P5_LIVE_APPROVED", "ORCHESTRATOR_P5_SCHEDULING_ENABLED"):
    assert os.environ.get(switch, "0") != "1", switch
from orchestrator.control_panel import ControlPanel
from orchestrator.delivery import DeliveryEngine
from orchestrator.upgrade_rollback import StateManager
root = tempfile.mkdtemp()
panel = ControlPanel(os.path.join(root, "panel"), operators={"op": ["halt", "resume"]})
assert panel.mode() == "RUNNING"
panel.halt(operator="op", reason="package self-check")
assert ControlPanel(os.path.join(root, "panel"), operators={"op": ["halt"]}).mode() == "HALTED"
policy = {"s": {"roles": ["r"], "recipients": ["t"], "scopes": ["c"], "actions": ["stage"]}}
engine = DeliveryEngine(os.path.join(root, "delivery"), policy)
assert engine.stage(delivery_id="d-1", idempotency_key="k-1", sender="s", recipient="t", role="r",
                    scope="c", text="synthetic")["state"] == "STAGED"
assert engine.restore("d-1")["text"] == b"synthetic"
state = StateManager(os.path.join(root, "state"))
state.set_version(1)
state.snapshot("base")
state.verify_snapshot("base")
print("imported", len(mods), "modules; switches closed; offline self-check passed")
PY
"$scratch/env/bin/orchestrator-v1" --help >/dev/null
echo "check_p12_package: OK"
