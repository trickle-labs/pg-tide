# Recover a failed delivery

Use matching 0.54.1 packages and a role permitted to manage the DLQ. Before
requesting another attempt, correct the destination failure, verify the
current destination and confirm that downstream processing deduplicates by
event identity. A restart after delivery can repeat the same event.

## Inspect the entry

```sql
SELECT id, pipeline_name, dedup_key, sink_name, error_kind, last_failed_at,
       attempt_count, retry_envelope IS NOT NULL AS can_retry,
       retry_requested_at, retried_at, resolved, resolved_at, resolved_by
FROM tide.relay_dlq
WHERE pipeline_name = 'my-pipeline'
ORDER BY last_failed_at DESC LIMIT 20;
```

Rows from earlier versions retain their original payload and failure history.
They lack the complete envelope needed to reproduce routing and identity. Use
a bounded replay from retained source rows when possible. If no source is
available, keep the entry unresolved for manual reconciliation.

## Bounded replay of retained source rows

Use the native simple-outbox replay command for historical events:

```bash
pg-tide replay execute --pipeline my-pipeline --from-id 42 --to-id 50 --batch-size 2 --postgres-url "$PG_TIDE_POSTGRES_URL"
```

The range is inclusive; gaps and empty ranges are normal. The CLI batch size
caps the configured pipeline batch size. Replay does not change live per-group
checkpoints, drain the DLQ, write live DLQ dispositions or create live delivery
receipts. A concurrent live worker may still advance its own checkpoint. A
poll or publish error terminates replay with an error; a prior batch or part
of a failed batch may already have reached the destination. Verify delivery
by stable event identity before retrying the range. Existing dry-run settings
still apply. The live DLQ retry command is separate.

## Request a retry

Use one of the following methods for an eligible unresolved entry. Replace
the example key with the exact value from inspection.

```sql
SELECT tide.dlq_requeue('my-pipeline', 'outbox_orders:42:0');
```

```bash
pg-tide replay dlq-requeue --pipeline my-pipeline --dedup-key 'outbox_orders:42:0' --postgres-url "$PG_TIDE_POSTGRES_URL"
```

Repeat the inspection query. A request timestamp means pending. The active
pipeline owner attempts one queued entry per scan for the matching sink.
Disabled pipelines, dry runs and bounded replays do not drain the queue.
Redelivery leaves the live checkpoint unchanged. After a failed attempt the
entry stays unresolved with a new attempt count and failure timestamp.
Correct the cause before requesting another attempt.

## Verify and clean up

Confirm the event identity at the destination and check for
`resolved_by = 'relay-redelivery'`. A manual resolution records the operator
instead and sends nothing. Use it only after independently reconciling the event.

```sql
SELECT tide.dlq_resolve('my-pipeline', 'outbox_orders:42:0');
```

Review retention requirements first. The following cleanup applies to all
pipelines and uses time since last failure, so a newly resolved old failure
can qualify immediately. Never purge unresolved rows.

```sql
SELECT tide.relay_dlq_purge(30);
```
