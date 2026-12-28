# P9 lossless delivery and recovery (offline simulation)

`orchestrator/delivery.py` implements offline delivery of original text and attachments
with identity checks, deduplication, receipts, chunking, reconciliation and crash recovery.
It uses only the Python standard library. It talks only to a caller-supplied simulated
transport and simulated receiver. It opens no network connection and does not change any
live transport, publication or billing switch. Those switches stay closed.

This module is not wired into the v1 CLI, the bridge, workflows or the read-only intake.
Runtime activation stays off.

## Content store

- Original text and each attachment are stored by SHA-256 under `objects/`.
- Files are written to a temporary name, fsynced, renamed, and the directory is fsynced.
- Every read re-hashes the bytes. A missing or changed object raises `IntegrityError`.
- When an intake digest is supplied, it must equal SHA-256 of the UTF-8 text, which is the
  digest recorded by the read-only intake. A mismatch is rejected and audited.
- `restore` rebuilds each part from its stored chunks, compares it with the stored object,
  and checks the intake digest again. The returned bytes are identical to the input.

## Identity and scope

`Policy` is an explicit allow-list of sender, role, recipient, scope and action.
Missing or unlisted values are denied. Only the recorded sender may send, retry or
reconcile. Only the recorded recipient may submit ACK or RESULT.

## Deduplication

A delivery is identified by `delivery_id` and `idempotency_key`, plus a payload hash over
content digests, attachment names, identities and the intake binding.

- Same ids and same payload: `DUPLICATE`, existing state returned.
- Same delivery id or same idempotency key with a different payload or pairing: `Conflict`.
  Nothing is overwritten.

## States

`STAGED -> SENDING -> ACKED -> RESULT_RECEIVED`

Other transitions:

- `SENDING -> UNKNOWN_OUTCOME` on timeout, disconnect, or an unrecognized response.
- `SENDING -> FAILED` when the receiver rejects.
- `UNKNOWN_OUTCOME -> RECONCILING` when reconciliation starts.
- `RECONCILING -> ACKED` when the receiver answers `RECEIVED` or `ACKED` for the same payload.
- `RECONCILING -> STAGED` with retry allowed only when the receiver answers `NOT_FOUND`.
- `RECONCILING -> UNKNOWN_OUTCOME` when the answer is missing, failed or unrecognized.
- `RECONCILING -> DEAD_LETTER` when the receiver holds a different payload for the key,
  or when `NOT_FOUND` arrives after the attempt limit.
- `ACKED -> FAILED` when a RESULT reports `FAILED`, or an ACK reports `REJECTED`.

ACK and RESULT must bind `delivery_id`, `idempotency_key`, `payload_hash`, recipient and scope.
RESULT is accepted only from `ACKED`.

## Reconcile before retry

While a delivery is `SENDING`, `UNKNOWN_OUTCOME` or `RECONCILING`, both `send` and `retry`
raise `BlindRetryRejected`. After `NOT_FOUND`, the delivery returns to `STAGED` and only
`retry` may send again, with the same idempotency key. A plain `send` is refused once an
attempt exists. If the receiver answers `RECEIVED` or `ACKED`, the state converges to
`ACKED` and no second delivery is made.

## Chunks

Each part is split into fixed-size chunks recorded in a manifest with per-chunk digests.
Chunks may arrive out of order. An identical repeated chunk is ignored. A repeated index
with different bytes, a wrong digest, an out-of-range index, or a missing chunk is rejected.
Reassembly checks the part size and SHA-256.

## Persistence and recovery

State changes are appended to `wal.jsonl`, a hash-chained log written with fsync.
Audit events are appended to `audit.jsonl` in the same format. A torn tail is truncated
during recovery. A corrupt record raises `IntegrityError`.

`recover` scans after a restart. A delivery left in `SENDING` or `RECONCILING` becomes
`UNKNOWN_OUTCOME`, so it cannot be resent before reconciliation.

Audit events cover staging, duplicates, conflicts, denials, integrity rejections, chunks,
sends, timeouts, reconciliation, recovery, ACK, RESULT and dead letters. Credential-like
fields are not written.

## Checks

```bash
python3.12 -B -W error -m unittest discover -s tests -v
bash scripts/check_v1_install.sh
```

## Not covered here

- Real transport, real receivers, real comment posting and production persistence.
- Cross-device delivery, upgrade and rollback, and long-running stability.
- Any live, publication or billing switch. These remain closed and need separate authorization.
- Production acceptance. Passing synthetic tests is not production acceptance.
