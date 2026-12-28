<#
.SYNOPSIS
Reproducible Windows Python 3.12 verification script for ai-team-orchestrator.

.DESCRIPTION
Runs on a native Windows host with Python 3.12 installed:
  1. Verifies os.name == 'nt' and msvcrt file-locking backend.
  2. Bytecode compilation (-B -W error).
  3. Full unittest suite (-B -W error).
  4. Offline wheel build, fresh venv installation, and CLI smoke test.
  5. Cross-process concurrent file-locking test (msvcrt.locking).
  6. Persistent global halt + restart + direct-send block test.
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
    & $VenvPy -m pip install --no-index --find-links $WheelDir ai-team-orchestrator
    if ($LASTEXITCODE -ne 0) { throw "Offline wheel install failed" }

    & $VenvCli --state $StateDir submit --title "win-smoke" --body "offline"
    if ($LASTEXITCODE -ne 0) { throw "CLI submit failed" }
    & $VenvCli --state $StateDir list
    if ($LASTEXITCODE -ne 0) { throw "CLI list failed" }

    Write-Host "=== 5. Concurrent cross-process msvcrt file lock test ==="
    $LockDir = Join-Path $WorkDir "lock-test"
    New-Item -ItemType Directory -Force -Path $LockDir | Out-Null
    & $VenvPy -B -c @"
import os, sys, subprocess
from orchestrator.delivery import AppendLog
d = r'$LockDir'
worker = 'import os, sys; from orchestrator.delivery import AppendLog; log = AppendLog(sys.argv[1]); [log.append({"pid": os.getpid(), "i": i}) for i in range(20)]'
procs = [subprocess.Popen([sys.executable, '-B', '-c', worker, d]) for _ in range(4)]
codes = [p.wait() for p in procs]
assert codes == [0, 0, 0, 0], codes
ok, recs = AppendLog(d).verify()
assert ok and len(recs) == 80, (ok, len(recs))
print('CONCURRENT_LOCK_OK: 80 records verified')
"@
    if ($LASTEXITCODE -ne 0) { throw "Concurrent lock test failed" }

    Write-Host "=== 6. Persistent global halt + restart + direct-send block test ==="
    $HaltDir = Join-Path $WorkDir "halt-test"
    New-Item -ItemType Directory -Force -Path $HaltDir | Out-Null
    & $VenvPy -B -c @"
import os
from orchestrator.control_panel import ControlPanel
root = r'$HaltDir'
panel = ControlPanel(os.path.join(root, 'panel'), authorized_operators=('op',))
panel.halt(operator='op', reason='win-drill')
"@
    if ($LASTEXITCODE -ne 0) { throw "Halt setup failed" }
    & $VenvPy -B -c @"
import os
from orchestrator.control_panel import ControlPanel
from orchestrator.delivery import DeliveryEngine, DeliveryHalted
root = r'$HaltDir'
panel = ControlPanel(os.path.join(root, 'panel'), authorized_operators=('op',))
assert panel.state()['status'] == 'HALTED'
engine = DeliveryEngine(os.path.join(root, 'delivery'))
calls = []
try:
    engine.send(idempotency_key='k1', payload={'x': 1}, transport=lambda env: calls.append(env))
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
mgr = StateManager(state, os.path.join(root, 'snapshots'), os.path.join(root, 'audit'))
mgr.snapshot('snap-1')
os.remove(os.path.join(state, 'slot', 'a.txt'))
os.rmdir(os.path.join(state, 'slot'))
with open(os.path.join(state, 'slot'), 'wb') as f:
    f.write(b'replaced-by-file')
res = mgr.rollback('snap-1')
assert res['ok'] is True, res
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
