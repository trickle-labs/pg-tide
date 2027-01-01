# Runbook: Backup and Restore

This runbook covers the v0.51.0 recovery boundary. PostgreSQL state can be
restored; an external destination is not rolled back with it.

## Logical backup

Take globals and a complete custom-format database dump before an extension
update. Stop the relay and quiesce all writers for the duration of the
backup when using the legacy sequence companion. Older pg_tide versions
can dump durable rows without their owned sequence state. From the
candidate checkout, save the missing sequence values alongside the dump
using the following script. On installations that register every durable
owned sequence for logical backup, the companion is empty.

```bash
pg_dumpall --globals-only --no-role-passwords > globals.sql
pg_dump --format=custom --file=pg-tide.dump "$PG_TIDE_POSTGRES_URL"
psql -XAtq -v ON_ERROR_STOP=1 "$PG_TIDE_POSTGRES_URL" \
  -f scripts/dump_extension_sequences.sql > pg-tide-sequences.sql
```

Restore roles first, then restore the database into a clean PostgreSQL 18
cluster with the same pg_tide extension artifact installed. Verify the
extension version, owners, grants, sequences, inbox tables, checkpoints, and
DLQ rows before starting the relay.

```bash
psql --file=globals.sql postgres
createdb restored
pg_restore --exit-on-error --dbname=restored pg-tide.dump
psql -X -v ON_ERROR_STOP=1 -d restored -f pg-tide-sequences.sql
```

Keep the companion with its matching dump and apply it only to that
restored database before any writes. Verify the saved sequence states.
Do not derive a sequence value from the highest retained row because
retention and rolled-back transactions can leave gaps.

Start the relay only after `pg-tide doctor` reports a compatible extension. New
events must continue from the restored source frontier; a checkpoint committed
after the restore point must not be recreated manually.

## Physical backup and PITR

Use PostgreSQL base backups and archived WAL for physical recovery. Restore the
cluster to the required recovery point, verify `pg_extension.extversion`, and
let new relay processes reacquire ownership. Leases, advisory locks, and
heartbeats are transient and must not be treated as restored authority.

Restoring before a checkpoint commit may redeliver an event. This is allowed
at-least-once behavior. The event identity remains stable and the destination
must apply its documented deduplication rule. pg_tide does not claim to roll
back NATS, Kafka, or webhook effects.

## Choosing the recovery action

- Use relay rollback only to run v0.50.0 against a v0.51.0 extension.
- Use an exact reverse extension migration only where the lifecycle policy marks
  the step reversible.
- Use database restore or PITR for the irreversible v0.50.0 → v0.51.0 boundary.

Never repair `pg_extension` or `tide` tables by hand.
