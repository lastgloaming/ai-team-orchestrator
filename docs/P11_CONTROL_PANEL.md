# P11 control panel (offline simulation)

`orchestrator/control_panel.py` aggregates local synthetic state into task, receipt and
anomaly views, and provides authorized halt and resume controls. It uses only the Python
standard library. It opens no network connection, renders no external resource, and does
not change any live transport, publication or billing switch.

The panel is not wired into the v1 CLI, the bridge or workflows. Runtime activation stays off.

## Views

- **Tasks**: state distribution and counts for pending, in-progress, blocked and done.
  When configured, the view includes the P8 read-only intake projection and the P10
  endpoint outbox cursors and queued counts. The v1 task database, when configured, is
  opened read-only.
- **Receipts**: P9 delivery states, ACK and RESULT association, idempotency key and
  payload binding, and the queue of deliveries waiting for reconciliation
  (`UNKNOWN_OUTCOME`, `RECONCILING`, `SENDING`).
- **Anomalies**: delivery conflicts, dead letters, failures, integrity rejections and
  permission denials; endpoint quarantine records; endpoint denials; offline deferred
  syncs. Items are classified by severity and can be filtered by severity or source.

## Halt

`halt` requires an operator who is explicitly allowed to halt. Unknown operators and
operators without that permission are denied and audited.

The halted state is written atomically and fsynced to `panel.json`. A new panel instance
on the same directory still reports `HALTED`.

While halted, `guard_dispatch`, `guarded_send` and `guarded_sync` refuse new dispatch,
delivery sends and endpoint sync. Each refusal is appended to the audit log.

## Resume

`resume` requires an authorized operator and a reason, and applies only while halted.
Before changing state it runs `precheck`:

- recovery scan turns interrupted `SENDING` or `RECONCILING` deliveries into
  `UNKNOWN_OUTCOME`;
- deliveries that still need reconciliation are listed;
- quarantined endpoint conflicts are listed and left in place.

Resume stays `HALTED` while any delivery needs reconciliation. Quarantined conflicts also
keep it halted unless the operator passes `acknowledge_anomalies=True`. Acknowledgement
does not clear the quarantine and does not resend anything. The precheck reports
`resent: 0` and `quarantine_cleared: 0`.

## Rendering

- `snapshot` returns a structured JSON-compatible dictionary.
- `render_text` returns a short terminal summary.
- `render_html` returns a self-contained static page. Values are HTML-escaped. The page
  has no external links, scripts or network requests, and a content security policy that
  allows only inline styles.

Every rendering includes the banner:
`OFFLINE SIMULATION - live transport, publication and billing switches are closed`.

## Checks

```bash
python3.12 -B -W error -m unittest discover -s tests -v
bash scripts/check_v1_install.sh
```

## Not covered here

- A served web UI, authentication against a real identity provider, and production storage.
- Automatic enforcement inside existing dispatch paths. The halt guard applies to calls
  routed through the panel guards.
- Any live, publication or billing switch. These remain closed and need separate authorization.
- Production acceptance. Passing synthetic tests is not production acceptance.
