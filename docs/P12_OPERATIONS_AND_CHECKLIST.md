# P12 operations and authorization checklist

This document covers offline installation, verification, upgrade, rollback, control panel
inspection, halt and recovery, and quarantine handling. Everything described as tested
here uses synthetic data and simulated transports.

Simulation passing is not production acceptance. 模拟通过不可报上线。

## Offline install and verification

```bash
python3.12 -B -W error -m unittest discover -s tests -v
python3.12 -B -W error -m py_compile orchestrator/*.py tests/*.py
bash scripts/check_v1_install.sh
bash scripts/check_p12_package.sh
```

`scripts/check_p12_package.sh` builds a wheel without network access, checks that the
wheel contains the platform, intake, delivery, adapter, control panel and upgrade
modules, installs the wheel into a fresh virtual environment, imports every module,
confirms the live switches are not enabled, and runs a small offline self-check.
Set `PYTHON` if the interpreter is not `python3`. The build needs `setuptools>=68`.

The package configuration in `pyproject.toml` includes every module under
`orchestrator`, so later modules are packaged without a separate list.

## Upgrade and rollback procedure

State managed by `orchestrator/upgrade_rollback.py` carries a `VERSION` marker.
Snapshots are stored under `snapshots/<id>/` with `snapshot_manifest.json`, which records
each file's relative path, byte size and SHA-256, plus a digest of the manifest itself.
The upgrade audit log is append-only and is not part of the snapshot, so a rollback does
not erase audit history.

Upgrade:

1. Call `upgrade(target_version, steps)`. The target must be greater than the current version.
2. A snapshot is taken before any migration step.
3. Migration steps run in order, then the version marker is updated.
4. If any step raises, the snapshot is verified and restored, and every restored file is
   checked against the manifest. The result status is `ROLLED_BACK`.

Manual rollback:

1. Call `rollback(snapshot_id, operator=..., reason=...)`.
2. The snapshot manifest and every snapshot file are verified first.
3. If the snapshot is missing or tampered with, the rollback is refused, a
   `ROLLBACK_REFUSED` audit record is written, and current state is left unchanged.
4. Otherwise files are restored and verified one by one, and a `ROLLBACK` audit record is written.

## Control panel inspection

1. Read `snapshot()` or `render_text()` and confirm the offline banner is present.
2. Check task buckets, the receipt reconcile queue, and anomalies by severity.
3. Check `verify_audit()` on the panel audit chain.

## Emergency halt and recovery

1. An authorized operator calls `halt(operator=..., reason=...)`. The halted state survives restart.
2. While halted, calls routed through `guard_dispatch`, `guarded_send` and `guarded_sync`
   are refused. Existing dispatch paths that do not use these guards are not automatically blocked.
3. Recovery calls `resume(operator=..., reason=...)`. The precheck runs a recovery scan,
   lists deliveries that need reconciliation, and lists quarantined conflicts.
4. Resume stays halted while any delivery needs reconciliation. Reconcile those first.
5. Quarantined conflicts also keep it halted unless the operator passes
   `acknowledge_anomalies=True`. They remain quarantined either way. Nothing is resent.

## Anomalies and quarantine

- Do not delete or edit `quarantine.jsonl` to clear a conflict. It is append-only evidence.
- Resolve a version conflict by preparing a new item with the current revision.
- Treat integrity failures as requiring inspection of the stored object before any retry.
- An `UNKNOWN_OUTCOME` delivery must be reconciled before any retry.

## Pending authorization: live checks and production acceptance

The following are not done and each needs separate authorization from the author before
any live attempt:

| Item | Status |
|---|---|
| Real GitHub API comment reads | Not authorized, not run |
| Real GitHub webhook or event delivery | Not authorized, not run |
| Real network synchronization across machines | Not authorized, not run |
| CI run on Python 3.12 | Not run; local checks used Python 3.13 |
| Web hosting or authentication deployment of the control panel | Not authorized, not run |
| Any real outbound send, publication or billing switch | Closed; enabling needs separate authorization |
| Production persistence and long-duration operation on real infrastructure | Not run |

Passing synthetic tests is not production acceptance. 模拟通过不可报上线。
