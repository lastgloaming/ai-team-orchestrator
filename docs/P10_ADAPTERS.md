# P10 endpoint adapters and sync (offline simulation)

`orchestrator/adapters.py` defines desktop, laptop and executor adapters, an offline
outbox, ordered resume, conflict quarantine and least-privilege checks. It uses only the
Python standard library and a caller-supplied simulated hub. It opens no network
connection and does not change any live transport, publication or billing switch.

The module is not wired into the v1 CLI, the bridge or workflows. Runtime activation stays off.

## Adapter contract

- `EndpointType` is `DESKTOP`, `LAPTOP` or `EXECUTOR`.
- `AdapterCapability` declares a capability and whether it is read-only.
- `EndpointProfile` declares the endpoint id, type, capabilities, scopes, actions,
  resource prefixes, maximum payload size and whether attachments are allowed.
- `SimulatedEndpointAdapter` exposes heartbeat, read, enqueue, sync and inbox application.
- Heartbeat reports the endpoint type, declared capabilities and simulated online state.

## Least privilege

Checks fail closed. An operation is denied when:

- the caller names a different endpoint,
- the scope or action is not granted,
- the resource is outside the granted prefixes,
- the resource path is absolute, contains `..`, empty segments, backslashes or a colon,
- the endpoint is read-only and the action is a write,
- attachments are not granted,
- the payload exceeds `max_payload_bytes`.

`grant` always rejects privilege escalation. Audit records do not store credentials.

## Offline queue and resume

Writes are stored in a local outbox with a sequence number, idempotency key and payload
hash. The state file is replaced atomically and fsynced. While the endpoint is offline,
`sync` leaves queued items in place and does not call the hub.

When the endpoint is online again, `sync` sends queued items in sequence order through
the P9 delivery engine.

- If a send ends in `UNKNOWN_OUTCOME`, the next sync reconciles with the hub first.
- `NOT_FOUND` allows a retry with the same idempotency key.
- `RECEIVED` or `ACKED` settles the item without sending it again.
- An unconfirmed reconciliation stops the cursor. Later items wait.

The outbox cursor advances only across items that are acknowledged or quarantined.
Restarting the adapter reloads the outbox and both cursors.

## Conflict isolation

The hub checks `expected_revision` and, when supplied, `expected_etag`.

- An expected revision lower than the stored revision is a version fork.
- An expected revision higher than the stored revision is out of order.
- A reused idempotency key with a different payload is a conflict.
- An etag mismatch is a conflict.

Each conflict is appended to `quarantine.jsonl` and audited. The stored resource is not
overwritten. The quarantined item is treated as settled, so later independent items
continue to sync.

Inbound records use an inbox cursor. A denied inbound record is quarantined and the
cursor still advances, so later records are not blocked. A gap defers later records.

## Checks

```bash
python3.12 -B -W error -m unittest discover -s tests -v
bash scripts/check_v1_install.sh
```

## Not covered here

- Real devices, real networks, real transports and production storage.
- Multi-process contention across machines.
- Any live, publication or billing switch. These remain closed and need separate authorization.
- Production acceptance. Passing synthetic tests is not production acceptance.
