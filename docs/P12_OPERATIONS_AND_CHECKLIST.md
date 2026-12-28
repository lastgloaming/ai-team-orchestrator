# P12 Operations and Release Checklist

All commands and workflows in this document are offline and synthetic.
They do not enable any live transport, publication or billing switch.

## Offline packaging check

Run from the repository root:

```bash
bash scripts/check_p12_package.sh
```

The script builds a wheel without network access, installs it in a temporary virtual
environment, checks the package entry points, runs the P12 soak and fault-injection
suite, and verifies that the version and live-switch defaults remain unchanged.

## Upgrade procedure

1. Run the pre-upgrade check and record a snapshot:
   `StateManager(state_dir, snapshot_dir, audit_dir).snapshot(label)`.
2. Confirm `verify_snapshot(label)` returns `ok=True`.
3. Apply the schema or state upgrade using `upgrade(target_version, migrate)`.
4. Confirm `schema_version()` matches the target version and the audit log verifies.

If the migration raises an error, `upgrade` restores the pre-upgrade snapshot
automatically and writes an `UPGRADE_FAILED_ROLLED_BACK` audit record.

## Rollback procedure

1. Call `StateManager.rollback(label)` (or pass `verify_first=True`, which is the default).
2. The snapshot manifest (including file hashes and directory layout) and every snapshot
   file are verified first.
3. If the snapshot is missing or tampered with, the rollback is refused, a
   `ROLLBACK_REFUSED` audit record is written, and current state is left unchanged.
4. Otherwise the target state is staged and verified in an isolated staging directory
   before switching, with a restore journal (`.restore_journal.json`) enabling
   automatic recovery if an interruption occurs mid-switch, and a `ROLLBACK` audit
   record is written.

## Control panel inspection

1. Read `snapshot()` or `render_text()` and confirm the offline banner is present.
2. Check task buckets, the receipt reconcile queue, and anomalies by severity.
3. Check `verify_audit()` on the panel audit chain.

## Emergency halt and recovery

1. An authorized operator calls `halt(operator=..., reason=...)`. The halted state is
   persisted atomically with cross-platform file locking to both the panel state and the
   shared control-domain halt state (`.orchestrator_halt.json`), surviving restarts and
   cross-process boundaries.
2. While halted, all outbound entry points in the control domain refuse new sends and
   record audit entries: `ControlPanel` guards, direct `DeliveryEngine.send` / `retry`,
   `SimulatedEndpointAdapter.sync`, queue claim/renew/final_claim/stage_rc1, CLI
   dispatch, bridge, and `IntegrationAdapter.dispatch_mock`. Read-only inspection and
   `reconcile` remain permitted.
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

## Windows Python 3.12 verification

File locking and atomic persistence are abstracted in `orchestrator/platform_io.py`:
- POSIX uses `fcntl.flock` and directory `fsync`.
- Windows (`os.name == "nt"`) uses `msvcrt.locking` for real cross-process locking
  (never disabled or degraded to a no-op), retries `os.replace` on transient sharing
  or read-only errors, and skips unsupported directory fd `fsync` while preserving file
  `fsync`.

To run the reproducible verification suite on a native Windows host with Python 3.12:

```powershell
powershell -ExecutionPolicy Bypass -File scripts\verify_windows_py312.ps1
```

The script covers:
1. Checking `os.name == "nt"`, Python 3.12, and the `msvcrt` lock backend.
2. `py_compile` and full `unittest discover -s tests` under `-B -W error`.
3. Offline wheel build, fresh virtual environment install, and `orchestrator-v1` CLI check.
4. Cross-process concurrent `msvcrt.locking` verification.
5. Persistent global halt + restart + direct `DeliveryEngine.send` block verification.
6. `StateManager` snapshot and file/directory swap rollback verification.

## Pending authorization: live checks and production acceptance

The following are not done and each needs separate authorization from the author before
any live attempt:

| Item | Status |
|---|---|
| Native Windows Python 3.12 host run (`scripts/verify_windows_py312.ps1`) | Not run; no authorized Windows host available (Linux contract tests only) |
| Real GitHub API comment reads | Not authorized, not run |
| Real GitHub webhook or event delivery | Not authorized, not run |
| Real network synchronization across machines | Not authorized, not run |
| Web hosting or authentication deployment of the control panel | Not authorized, not run |
| Any real outbound send, publication or billing switch | Closed; enabling needs separate authorization |
| Production persistence and long-duration operation on real infrastructure | Not run |

Passing synthetic tests is not production acceptance. 模拟通过不可报上线。
