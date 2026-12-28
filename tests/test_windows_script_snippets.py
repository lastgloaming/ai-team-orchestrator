"""Extract and execute embedded Python snippets from scripts/verify_windows_py312.ps1.

Ensures the PowerShell verification script stays strictly synchronized with
current orchestrator APIs (platform_io, AppendLog, ControlPanel, DeliveryEngine,
StateManager, and v1 CLI). On Linux this exercises the POSIX fcntl backend through
platform_io; native Windows msvcrt execution still requires running the .ps1 script
on a Windows Python 3.12 host.
"""
import json
import os
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
PS1_PATH = REPO_ROOT / "scripts" / "verify_windows_py312.ps1"


class WindowsScriptSnippetsTests(unittest.TestCase):
    def test_embedded_python_snippets_execute_cleanly(self):
        ps1_text = PS1_PATH.read_text(encoding="utf-8")
        blocks = re.findall(r'@"\n(.*?)\n"@', ps1_text, flags=re.DOTALL)
        self.assertEqual(len(blocks), 4, "expected 4 embedded Python snippets in verify_windows_py312.ps1")

        with tempfile.TemporaryDirectory() as root:
            repls = {
                "$LockDir": os.path.join(root, "lock-test"),
                "$HaltDir": os.path.join(root, "halt-test"),
                "$RbDir": os.path.join(root, "rollback-test"),
            }
            for d in repls.values():
                os.makedirs(d, exist_ok=True)
            env = dict(os.environ, PYTHONPATH=str(REPO_ROOT))

            outputs = []
            for idx, code in enumerate(blocks, 1):
                rendered = code
                for placeholder, real_dir in repls.items():
                    rendered = rendered.replace(placeholder, real_dir)
                proc = subprocess.run(
                    [sys.executable, "-B", "-W", "error", "-c", rendered],
                    cwd=str(REPO_ROOT), env=env, capture_output=True, text=True, check=False,
                )
                self.assertEqual(proc.returncode, 0, msg=f"snippet {idx} failed: {proc.stdout}\n{proc.stderr}")
                outputs.append(proc.stdout.strip())

            self.assertIn("CONCURRENT_LOCK_OK", outputs[0])
            self.assertIn("HALT_SET_OK", outputs[1])
            self.assertIn("HALT_RESTART_OK", outputs[2])
            self.assertIn("ROLLBACK_OK", outputs[3])

    def test_ps1_cli_commands_match_v1_cli(self):
        ps1_text = PS1_PATH.read_text(encoding="utf-8")
        self.assertIn("--db $DbPath --config $PolicyPath sync", ps1_text)
        self.assertIn("--db $DbPath --config $PolicyPath claim", ps1_text)
        self.assertNotIn("--state $StateDir submit", ps1_text)

        with tempfile.TemporaryDirectory() as root:
            policy = os.path.join(root, "policy.json")
            db = os.path.join(root, "queue.sqlite")
            with open(policy, "w", encoding="utf-8") as fh:
                json.dump({
                    "stop": False,
                    "tasks": [{"id": "fixture", "repository": "example/alpha", "kind": "research",
                               "authorization": "v1", "priority": 1, "units": 1}],
                    "authorizations": {"fixture": "v1"},
                    "budget": {"remaining": 5, "reserve": 1, "window": "fixture"},
                }, fh)
            env = dict(os.environ, PYTHONPATH=str(REPO_ROOT))
            for args, expected_status in [
                (["sync"], None),
                (["claim"], "CLAIMED"),
                (["claim"], "NOOP"),
            ]:
                proc = subprocess.run(
                    [sys.executable, "-B", "-W", "error", "-m", "orchestrator.v1",
                     "--db", db, "--config", policy, *args],
                    cwd=str(REPO_ROOT), env=env, capture_output=True, text=True, check=False,
                )
                self.assertEqual(proc.returncode, 0, msg=proc.stderr)
                if expected_status is not None:
                    self.assertEqual(json.loads(proc.stdout)["status"], expected_status)


if __name__ == "__main__":
    unittest.main()
