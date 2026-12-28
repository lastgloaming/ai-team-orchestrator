<#
.SYNOPSIS
Reproducible Windows Python 3.12 verification script for ai-team-orchestrator.

.DESCRIPTION
Runs on a native Windows host with Python 3.12 installed:
  1. Verifies os.name == 'nt' and msvcrt file-locking backend.
  2. Bytecode compilation (-B -W error).
  3. Full unittest suite (-B -W error).
  4. Offline wheel build, fresh venv installation, and CLI smoke test.
  5. Cross-process concurrent file-locking test (4 subprocesses via platform_io / msvcrt.locking).
  6. Persistent global halt + restart + deep-directory direct-send block test.
  7. StateManager snapshot + file/directory swap rollback test.

.EXAMPLE
powershell -ExecutionPolicy Bypass -File scripts\verify_windows_py312.ps1
#>
[CmdletBinding()]
param(
    [string]$PythonExe = "py",
    [string[]]$PythonArgs = @("-3.12")
)

$ErrorActionPreference = "Stop"
$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
Set-Location $RepoRoot

function Invoke-Py {
    param([string[]]$ArgsList)
    & $PythonExe @PythonArgs @ArgsList
    if ($LASTEXITCODE -ne 0) {
        throw "Python command failed (exit $LASTEXITCODE): $($ArgsList -join ' ')"
    }
}

Write-Host "=== 1. Check Windows Python 3.12 and msvcrt lock backend ==="
Invoke-Py @("-B", "-c", "import os, sys; from orchestrator.platform_io import lock_backend; print(sys.version); assert os.name == 'nt', os.name; assert sys.version_info[:2] == (3, 12), sys.version_info; assert lock_backend() == 'msvcrt', lock_backend(); print('BACKEND_OK: msvcrt')")

Write-Host "=== 2. Compile check (-B -W error) ==="
$PyFiles = @(Get-ChildItem -Path "orchestrator", "tests" -Filter "*.py" | ForEach-Object { $_.FullName })
Invoke-Py (@("-B", "-W", "error", "-m", "py_compile") + $PyFiles)

Write-Host "=== 3. Full unittest suite (-B -W error) ==="
Invoke-Py @("-B", "-W", "error", "-m", "unittest", "discover", "-s", "tests")

Write-Host "=== 4. Offline wheel build, venv install, and CLI check ==="
$WorkDir = Join-Path ([System.IO.Path]::GetTempPath()) ("orch-win312-" + [guid]::NewGuid().ToString("N"))
$WheelDir = Join-Path $WorkDir "wheels"
$VenvDir = Join-Path $WorkDir "venv"
$StateDir = Join-Path $WorkDir "cli-state"
New-Item -ItemType Directory -Force -Path $WheelDir, $StateDir | Out-Null

try {
    Invoke-Py @("-m", "pip", "wheel", "--no-build-isolation", "--no-deps", "--wheel-dir", $WheelDir, $RepoRoot)
    Invoke-Py @("-m", "venv", $VenvDir)
    $VenvPy = Join-Path $VenvDir "Scripts\python.exe"
    $VenvCli = Join-Path $VenvDir "Scripts\orchestrator-v1.exe"
    $VenvBridge = Join-Path $VenvDir "Scripts\orchestrator-v1-bridge.exe"
    & $VenvPy -m pip install --no-index --find-links $WheelDir ai-team-orchestrator
    if ($LASTEXITCODE -ne 0) { throw "Offline wheel install failed" }

    $PolicyPath = Join-Path $StateDir "policy.json"
    $DbPath = Join-Path $StateDir "queue.sqlite"
    '{"stop":false,"tasks":[{"id":"fixture","repository":"example/alpha","kind":"research","authorization":"v1","priority":1,"units":1}],"authorizations":{"fixture":"v1"},"budget":{"remaining":5,"reserve":1,"window":"fixture"}}' | Set-Content -Path $PolicyPath -Encoding UTF8
    & $VenvBridge --help | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "CLI bridge --help failed" }
    & $VenvCli --db $DbPath --config $PolicyPath sync
    if ($LASTEXITCODE -ne 0) { throw "CLI sync failed" }
    $Claim1 = (& $VenvCli --db $DbPath --config $PolicyPath claim) | ConvertFrom-Json
    if ($Claim1.status -ne "CLAIMED") { throw "Expected CLAIMED, got $($Claim1.status)" }
    $Claim2 = (& $VenvCli --db $DbPath --config $PolicyPath claim) | ConvertFrom-Json
    if ($Claim2.status -ne "NOOP") { throw "Expected NOOP, got $($Claim2.status)" }

    Write-Host "=== 5. Concurrent cross-process file lock test (4 subprocesses) ==="
    $LockDir = Join-Path $WorkDir "lock-test"
    New-Item -ItemType Directory -Force -Path $LockDir | Out-Null
    & $VenvPy -B -c @"
import os, sys, subprocess
from orchestrator.delivery import AppendLog

d = r'$LockDir'
worker_py = os.path.join(d, 'lock_worker.py')
with open(worker_py, 'w', encoding='utf-8') as fh:
    fh.write(
        'import os, sys\n'
        'from orchestrator.delivery import AppendLog\n'
        'from orchestrator.platform_io import acquire_lock, open_lock_file, release_lock\n'
        'd = sys.argv[1]\n'
        'lock_path = os.path.join(d, ".lock")\n'
        'counter_path = os.path.join(d, "counter.txt")\n'
        'log = AppendLog(os.path.join(d, "log.jsonl"))\n'
        'for i in range(20):\n'
        '    fd = open_lock_file(lock_path)\n'
        '    try:\n'
        '        acquire_lock(fd, shared=False)\n'
        '        n = int(open(counter_path, "r", encoding="utf-8").read().strip()) if os.path.exists(counter_path) else 0\n'
        '        with open(counter_path, "w", encoding="utf-8") as cf:\n'
        '            cf.write(str(n + 1))\n'
        '        log.append("LOCK_TICK", {"pid": os.getpid(), "i": i, "n": n + 1})\n'
        '    finally:\n'
        '        release_lock(fd)\n'
        '        os.close(fd)\n'
    )

procs = [subprocess.Popen([sys.executable, '-B', worker_py, d]) for _ in range(4)]
codes = [p.wait() for p in procs]
assert codes == [0, 0, 0, 0], codes
with open(os.path.join(d, 'counter.txt'), 'r', encoding='utf-8') as cf:
    total = int(cf.read().strip())
recs = AppendLog(os.path.join(d, 'log.jsonl')).records()
assert total == 80 and len(recs) == 80, (total, len(recs))
print('CONCURRENT_LOCK_OK: 80 locked updates and records verified')
"@
    if ($LASTEXITCODE -ne 0) { throw "Concurrent lock test failed" }

    Write-Host "=== 6. Persistent global halt + restart + deep-dir direct-send block test ==="
    $HaltDir = Join-Path $WorkDir "halt-test"
    New-Item -ItemType Directory -Force -Path $HaltDir | Out-Null
    & $VenvPy -B -c @"
import os
from orchestrator.control_panel import ControlPanel

root = r'$HaltDir'
panel = ControlPanel(os.path.join(root, 'panel'), operators={'op': ['halt', 'resume']})
res = panel.halt(operator='op', reason='win-drill')
assert res['mode'] == 'HALTED' and res['in_flight_count'] == 0, res
print('HALT_SET_OK')
"@
    if ($LASTEXITCODE -ne 0) { throw "Halt setup failed" }
    & $VenvPy -B -c @"
import os
from orchestrator.control_panel import ControlPanel
from orchestrator.delivery import DeliveryEngine, DeliveryHalted

root = r'$HaltDir'
rules = {'s': {'roles': ['r'], 'recipients': ['t'], 'scopes': ['c'], 'actions': ['stage', 'send', 'retry', 'reconcile']}}
panel = ControlPanel(os.path.join(root, 'panel'), operators={'op': ['halt', 'resume']})
assert panel.mode() == 'HALTED', panel.mode()
engine = DeliveryEngine(os.path.join(root, 'a', 'b', 'c', 'delivery'), rules)
engine.stage(delivery_id='d-1', idempotency_key='k-1', sender='s', recipient='t', role='r', scope='c', text='win')
calls = []
class Tx:
    def send(self, env):
        calls.append(env)
        return {'status': 'ACKED'}
try:
    engine.send('d-1', Tx(), actor='s')
    raise AssertionError('direct send was not blocked')
except DeliveryHalted:
    pass
assert calls == [], calls
print('HALT_RESTART_OK')
"@
    if ($LASTEXITCODE -ne 0) { throw "Halt restart verification failed" }

    Write-Host "=== 7. StateManager rollback + file/directory swap test ==="
    $RbDir = Join-Path $WorkDir "rollback-test"
    New-Item -ItemType Directory -Force -Path $RbDir | Out-Null
    & $VenvPy -B -c @"
import os
from orchestrator.upgrade_rollback import StateManager

root = r'$RbDir'
state = os.path.join(root, 'state')
os.makedirs(os.path.join(state, 'slot'), exist_ok=True)
with open(os.path.join(state, 'slot', 'a.txt'), 'wb') as f:
    f.write(b'v1')
mgr = StateManager(state)
mgr.set_version(1)
mgr.snapshot('snap-1')
os.remove(os.path.join(state, 'slot', 'a.txt'))
os.rmdir(os.path.join(state, 'slot'))
with open(os.path.join(state, 'slot'), 'wb') as f:
    f.write(b'replaced-by-file')
res = mgr.rollback('snap-1', operator='op', reason='win-drill')
assert res['status'] == 'ROLLED_BACK', res
assert os.path.isdir(os.path.join(state, 'slot'))
with open(os.path.join(state, 'slot', 'a.txt'), 'rb') as f:
    assert f.read() == b'v1'
print('ROLLBACK_OK')
"@
    if ($LASTEXITCODE -ne 0) { throw "Rollback verification failed" }

    Write-Host "ALL WINDOWS PYTHON 3.12 CHECKS PASSED."
}
finally {
    if (Test-Path $WorkDir) {
        Remove-Item -Recurse -Force $WorkDir -ErrorAction SilentlyContinue
    }
}
