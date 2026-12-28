# P8 integration: read-only intake and the v1 platform

This branch combines the v1 platform (private task queue, review handoff, candidate rc1
correlation) with the minimal read-only GitHub comment intake already on `main`.
Both sides are kept as they were. The intake module, its tests, the platform modules,
the `orchestrator-v1` and `orchestrator-v1-bridge` entry points and all earlier tests
are unchanged.

## Read-only link

`orchestrator/intake_view.py` gives platform operators a read-only view of records that
the intake has already staged.

- `read_intake_ledger(directory, repo=..., pr=...)` reads an existing intake ledger
  directory. It never creates the directory, never creates or repairs tier files, and
  never truncates a torn tail. It takes a shared lock only when the intake lock file
  already exists.
- `project_intake_state(state, repo=..., pr=...)` projects a state mapping returned by
  `TieredLog.state()` without touching disk.

The intake stores comment ids, body digests and timestamps, not comment bodies. The view
therefore reports `bodies_stored: false`. Lossless delivery of original text is not part
of this view.

Every view reports `platform_action: "NONE"`, `delivery: "BLOCKED"` and
`execution: "UNVERIFIED"`. The view does not create tasks, claim work, dispatch, or send.
A conflict lock is reported as `LOCKED`. A missing, torn, corrupt or incompletely sealed
ledger is reported as `UNCONFIRMED` and is left as it is.

The repository and pull request must be supplied explicitly, using the same scope rules as
the intake transport. The ledger directory itself does not record that scope.

## Unchanged boundaries

- Intake runtime activation stays off. No workflow calls the intake or the view.
- Existing live transport, publication and billing gates stay closed and default off.
- Tests use isolated synthetic data and local fake transports only.

## Checks

```bash
python3.12 -B -W error -m unittest discover -s tests -v
bash scripts/check_v1_install.sh
```
