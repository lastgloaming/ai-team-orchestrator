"""P8 integration regression: read-only intake and the v1 platform side by side, synthetic only."""
import hashlib
import os
import sqlite3
import stat
import sys
import tempfile
import unittest
from pathlib import Path

sys.dont_write_bytecode = True
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from orchestrator import control_ingest as intake  # noqa: E402
from orchestrator import intake_view  # noqa: E402
from orchestrator.v1 import Queue, Task  # noqa: E402

REPO, PR, PP = "fixture-owner/example-ledger", 47, 10


def comment(cid, body="synthetic body"):
    api = f"{intake.API}/repos/{REPO}/issues"
    stamp = f"2099-01-01T00:00:{cid % 60:02d}Z"
    return {"id": cid, "issue_url": f"{api}/{PR}", "body": body, "created_at": stamp, "updated_at": stamp}


class Fake:
    def __init__(self, comments):
        self.comments = sorted(comments, key=lambda c: c["id"])
        self.methods = []

    def get(self, url):
        self.methods.append("GET")
        t = intake.GuardedTransport(self, REPO, PR)
        kind, a, page = t.check(url)
        if kind == "one":
            hit = [c for c in self.comments if c["id"] == a]
            return intake.Response(200, {}, dict(hit[0])) if hit else intake.Response(404, {}, {})
        chunk = [dict(c) for c in self.comments[(page - 1) * a: page * a]]
        last = max(1, -(-len(self.comments) // a))
        rels = ([f'<{t.list_url(a, page + 1)}>; rel="next"'] if page < last else []) + \
               ([f'<{t.list_url(a, page - 1)}>; rel="prev"'] if page > 1 else [])
        if not rels:
            rels = [f'<{t.list_url(a, 1)}>; rel="last"']
        return intake.Response(200, {"Link": ", ".join(rels)}, chunk)


def snapshot(directory):
    out = {}
    for name in sorted(os.listdir(directory)):
        path = os.path.join(directory, name)
        info = os.lstat(path)
        data = Path(path).read_bytes() if stat.S_ISREG(info.st_mode) else b""
        out[name] = (stat.S_IMODE(info.st_mode), hashlib.sha256(data).hexdigest(), info.st_size)
    return out


def queue_rows(path):
    db = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    try:
        return db.execute("SELECT id,state FROM v1_task ORDER BY id").fetchall()
    finally:
        db.close()


class P8Integration(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = self.tmp.name
        self.ledger = os.path.join(self.root, "intake")

    def tearDown(self):
        self.tmp.cleanup()

    def staged(self, bodies=("synthetic alpha", "synthetic beta", "synthetic gamma"), cap=(100,)):
        comments = [comment(1000 + i, body) for i, body in enumerate(bodies)]
        log = intake.TieredLog(self.ledger, capacities=cap)
        intake.seed_checkpoint(log, PP, 1, [c["id"] for c in comments][:1], "synthetic-test-fixture")
        fake = Fake(comments)
        transport = intake.GuardedTransport(fake, REPO, PR)
        status, _, new = intake.catch_up(transport, log, per_page=PP)
        return comments, fake, status, new

    def platform(self):
        path = os.path.join(self.root, "queue.sqlite")
        queue = Queue(path)
        config = {"stop": False, "tasks": [], "authorizations": {}, "budget": {"remaining": 5, "reserve": 1, "window": "fixture"}}
        queue.add([Task(id="fixture", repository="example/alpha", kind="research", authorization="v1",
                        priority=1, units=1)], config)
        return path, queue

    def test_both_modules_import_and_platform_entry_points_exist(self):
        import orchestrator.control_rc1  # noqa: F401
        import orchestrator.integration_adapter  # noqa: F401
        import orchestrator.v1 as v1
        import orchestrator.v1_bridge as bridge
        self.assertTrue(callable(v1.main) and callable(bridge.main))
        self.assertTrue(callable(intake.on_event) and callable(intake.catch_up))
        root = Path(__file__).resolve().parents[1]
        scripts = (root / "pyproject.toml").read_text()
        self.assertIn('orchestrator-v1 = "orchestrator.v1:main"', scripts)
        self.assertIn('orchestrator-v1-bridge = "orchestrator.v1_bridge:main"', scripts)

    def test_staged_intake_is_projected_without_bodies_or_writes(self):
        comments, fake, status, new = self.staged()
        self.assertEqual(status, "COMPLETE")
        self.assertEqual(new, [1000, 1001, 1002])
        path, _ = self.platform()
        before_ledger, before_rows = snapshot(self.ledger), queue_rows(path)
        view = intake_view.read_intake_ledger(self.ledger, repo=REPO, pr=PR)
        self.assertEqual(view["status"], "STAGED")
        self.assertEqual([c["id"] for c in view["comments"]], [1000, 1001, 1002])
        self.assertEqual(view["comments"][1]["digest"], hashlib.sha256(b"synthetic beta").hexdigest())
        self.assertEqual(view["checkpoint"]["first_id"], 1000)
        self.assertEqual((view["platform_action"], view["delivery"], view["execution"]),
                         ("NONE", "BLOCKED", "UNVERIFIED"))
        self.assertIs(view["bodies_stored"], False)
        text = repr(view)
        for body in ("synthetic alpha", "synthetic beta", "synthetic gamma"):
            self.assertNotIn(body, text)
        self.assertEqual(snapshot(self.ledger), before_ledger)
        self.assertEqual(queue_rows(path), before_rows)
        self.assertEqual(set(fake.methods), {"GET"})
        same = intake_view.project_intake_state(intake.TieredLog(self.ledger).state(), repo=REPO, pr=PR)
        self.assertEqual(same["comments"], view["comments"])

    def test_rotated_tiers_are_read(self):
        self.staged(cap=(1,))
        self.assertGreater(len([n for n in os.listdir(self.ledger) if intake.TIER_RE.match(n)]), 1)
        before = snapshot(self.ledger)
        view = intake_view.read_intake_ledger(self.ledger, repo=REPO, pr=PR)
        self.assertEqual(view["status"], "STAGED")
        self.assertEqual([c["id"] for c in view["comments"]], [1000, 1001, 1002])
        self.assertEqual(snapshot(self.ledger), before)

    def test_conflict_lock_is_reported_and_left_in_place(self):
        comments, _, _, _ = self.staged()
        log = intake.TieredLog(self.ledger)
        changed = dict(comments[1], body="synthetic changed")
        result = intake.on_event(intake.GuardedTransport(Fake([changed]), REPO, PR), log, 1001)
        self.assertTrue(result.startswith("UNCONFIRMED"))
        before = snapshot(self.ledger)
        view = intake_view.read_intake_ledger(self.ledger, repo=REPO, pr=PR)
        self.assertEqual(view["status"], "LOCKED")
        self.assertEqual(view["platform_action"], "NONE")
        self.assertEqual(len(view["locks"]), 1)
        self.assertEqual(snapshot(self.ledger), before)

    def test_torn_tail_is_unconfirmed_and_not_repaired(self):
        self.staged()
        active = sorted(n for n in os.listdir(self.ledger) if intake.TIER_RE.match(n))[-1]
        with open(os.path.join(self.ledger, active), "ab") as fh:
            fh.write(b'{"seq":')
        before = snapshot(self.ledger)
        view = intake_view.read_intake_ledger(self.ledger, repo=REPO, pr=PR)
        self.assertEqual(view["status"], "UNCONFIRMED")
        self.assertIn("torn tail", view["reason"])
        self.assertEqual(view["comments"], [])
        self.assertEqual(snapshot(self.ledger), before)

    def test_missing_ledger_is_not_created(self):
        missing = os.path.join(self.root, "absent")
        view = intake_view.read_intake_ledger(missing, repo=REPO, pr=PR)
        self.assertEqual(view["status"], "UNCONFIRMED")
        self.assertFalse(os.path.exists(missing))
        empty = os.path.join(self.root, "empty")
        os.mkdir(empty)
        self.assertEqual(intake_view.read_intake_ledger(empty, repo=REPO, pr=PR)["status"], "UNCONFIRMED")
        self.assertEqual(os.listdir(empty), [])

    def test_corrupt_record_is_unconfirmed(self):
        self.staged()
        active = sorted(n for n in os.listdir(self.ledger) if intake.TIER_RE.match(n))[-1]
        path = os.path.join(self.ledger, active)
        raw = Path(path).read_bytes().replace(b'"EVENT"', b'"EVEND"', 1)
        Path(path).write_bytes(raw)
        before = snapshot(self.ledger)
        self.assertEqual(intake_view.read_intake_ledger(self.ledger, repo=REPO, pr=PR)["status"], "UNCONFIRMED")
        self.assertEqual(snapshot(self.ledger), before)

    def test_scope_must_be_explicit(self):
        self.staged()
        for repo, pr in ((REPO, True), (REPO, 0), ("fixture-owner/..", PR), ("owner/repo/extra", PR)):
            with self.assertRaises(intake.ScopeError):
                intake_view.read_intake_ledger(self.ledger, repo=repo, pr=pr)

    def test_live_switches_stay_closed_in_workflows(self):
        root = Path(__file__).resolve().parents[1]
        mock = (root / ".github/workflows/mock.yml").read_text()
        self.assertEqual(mock.count("ORCHESTRATOR_LIVE_APPROVED: '0'"), 2)
        self.assertNotIn("intake_view", mock)
        self.assertIn("bash scripts/check_v1_install.sh", mock)


if __name__ == "__main__":
    unittest.main()
