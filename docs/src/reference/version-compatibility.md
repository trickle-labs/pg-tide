# Version compatibility

The v0.54.4 lifecycle policy is the machine-readable source of truth:
[`lifecycle-compatibility-v1.json`](../../../schemas/lifecycle-compatibility-v1.json).
The checker compares this matrix with packaged migrations, required tests,
release controls, examples, evidence, and this page.

## Supported lifecycle matrix

<!-- BEGIN LIFECYCLE MATRIX -->
| Extension | Relay | Status | Required test |
|---|---|---|---|
| 0.54.4 | 0.54.4 | supported | `lifecycle-compatibility-pr` |
| 0.54.4 | 0.54.3 | rejected | `lifecycle-compatibility-pr` |
| 0.54.3 | 0.54.4 | rejected | `lifecycle-compatibility-pr` |
| 0.54.3 | 0.54.3 | supported | `lifecycle-compatibility-pr` |
| 0.54.3 | 0.54.2 | rejected | `lifecycle-compatibility-pr` |
| 0.54.2 | 0.54.3 | rejected | `lifecycle-compatibility-pr` |
| 0.54.2 | 0.54.2 | supported | `lifecycle-compatibility-pr` |
| 0.54.2 | 0.54.1 | rejected | `lifecycle-compatibility-pr` |
| 0.54.1 | 0.54.2 | rejected | `lifecycle-compatibility-pr` |
| 0.54.1 | 0.54.1 | supported | `lifecycle-compatibility-pr` |
| 0.51.0 | 0.51.0 | supported | `lifecycle-adjacent-pr` |
| 0.51.0 | 0.52.0 | supported | `lifecycle-compatibility-pr` |
| 0.52.0 | 0.52.0 | supported | `lifecycle-compatibility-pr` |
| 0.52.0 | 0.53.0 | supported | `lifecycle-compatibility-pr` |
| 0.53.0 | 0.53.0 | supported | `lifecycle-compatibility-pr` |
| 0.53.0 | 0.54.0 | supported | `lifecycle-compatibility-pr` |
| 0.54.0 | 0.54.0 | supported | `lifecycle-compatibility-pr` |
| 0.53.0 | 0.52.0 | rejected | `lifecycle-compatibility-pr` |
| 0.54.0 | 0.53.0 | rejected | `lifecycle-compatibility-pr` |
| <0.53.0 | 0.54.0 | rejected | `lifecycle-compatibility-pr` |
| >0.54.0 | 0.54.0 | rejected | `lifecycle-compatibility-pr` |
<!-- END LIFECYCLE MATRIX -->

The supported production extension floor remains v0.47.0. Upgrade through
every adjacent migration. For the v0.51.0 to v0.52.0 upgrade, replace relays
with v0.52.0 before updating the extension. The v0.51.0 relay cannot run after
the extension reaches v0.52.0.

## Rollback and recovery

The v0.54.0 extension migration is transactional. If it fails before commit,
retry from the committed v0.53.0 state. After commit, restore a v0.53.0 backup
or use PITR before rolling the relay back.

PostgreSQL recovery does not roll back NATS, Kafka, or webhook destinations.
Restoring before a checkpoint commit may redeliver an accepted event. Delivery
remains at-least-once. Stable event identities and destination-side
deduplication are required.

Do not edit PostgreSQL system catalogs or `tide` tables to repair a lifecycle
transition. Follow the migration policy and retain the recorded evidence.

### Patch upgrade from 0.54.0

Back up the database and stop the relay. Install the matching 0.54.1 packages,
then run `ALTER EXTENSION pg_tide UPDATE TO '0.54.1';` before starting the
0.54.1 relay. Confirm the installed version and verify the conversion and DLQ
regressions in a disposable environment. On error before commit, retry after
correcting the cause. After commit restore the pre-upgrade database and
matching binaries together. The new relay requires the patch schema.


### Patch upgrade from 0.54.1

Stop publishers, live relays and bounded replay before installing the matching
0.54.2 packages and running `ALTER EXTENSION pg_tide UPDATE TO '0.54.2';`.
The registry starts empty; pre-upgrade objects are not inferred to be owned.
Restart only matching relays, and do not schedule automatic reclamation.
The migration is transactional; retry before commit, or restore the
pre-upgrade backup and matching binaries after commit.

The extension-owner-only `tide.claim_check_reclaim` maintenance API defaults
to dry-run, examines at most 100 registry entries and returns a cursor plus
examined, referenced, missing, mismatched, eligible, reclaimed and logical
byte counts. Missing/mismatched entries require review. Reclamation requires
complete quiescence of all writers, relays, replay and other large-object
users; the confirmation flag alone is not proof of quiescence. Use one bounded
transaction per batch with a statement timeout and record the returned
counts and cursor. Separate database storage monitoring from logical bytes
reclaimed; actual heap space recovery depends on PostgreSQL vacuum. There
is no automatic cleanup schedule. Restore the full database including large
objects, comments, registry data and role ownership; do not adopt legacy
objects based on payload references.

### Claim-check reader protocol (verification candidate)

Normal extension/relay version compatibility is necessary for delivery, but it
does not establish online claim-check reclamation safety. Earlier builds with
the same 0.54.2 package version may select outbox rows and release the relation
lock before fetching the large-object bytes. An already-running older process
is not excluded by a startup version check.

The synchronized and cancellation-safe relay build exposes the independent
reader protocol through an offline probe:

```text
pg-tide --claim-check-reader-protocol
1
```

The probe exits before reading configuration or connecting to PostgreSQL.
An absent probe, missing/unknown protocol, or an earlier build without
reviewed artifact evidence is incompatible for the reader-inventory check.
A package version or mutable container tag alone is not evidence. Record
the SHA-256 of the actual deployed executable (or immutable image artifact
containing it), verify the artifact's provenance and probe output, and retain
an independently reviewed allowlist of digests. Do not run unidentified
executables to obtain evidence.

The offline preflight accepts two operator-controlled JSON documents. The
approval document has schema version 1 and an `artifacts` array of reviewed
`{"sha256": "<64 lowercase hex digits>", "protocol": 1}` objects. The
deployment inventory has schema version 1, `complete: true`, and a nonempty
`readers` array; each record has `id`, `kind` (`live` or `replay`),
`sha256` and `protocol`. Include every existing and restartable reader path,
including dormant replay jobs, failover replicas, old deployment revisions
that can restart, and rollback configurations. External and unknown reader
types are rejected. A partial inventory must not be marked complete.

```bash
python3 scripts/check_claim_check_reader_gate.py \
  --inventory reader-inventory.json --approved-artifacts reviewed-artifacts.json
```

A zero exit status means only that the supplied inventory passes the
versioned artifact compatibility preflight. A nonzero exit status rejects
legacy, mixed, unknown, malformed, unreviewed or incomplete evidence.
Even a passing inventory always reports `online_reclamation_allowed: false`,
`automatic_reclamation_allowed: false` and `maintenance_mode: quiesced-only`.
This is not authorization, discovery of active sessions, artifact attestation,
or a database-enforced reader admission gate.

Before any online enablement, implement and independently verify a
database-enforced admission boundary that excludes old/unregistered readers
and prevents old builds from rejoining, including connection and credential
rotation, session drain, replay authorization and rollback control. Test
actual old/current binaries in a disposable deployment. Until then, stop all
publishers, readers and independent large-object access for destructive
reclamation. No automatic reclamation is enabled.

### Patch upgrade from 0.54.2 (reader admission foundation)

Stop publishers, relays and replay, take a verified backup, and install
matching 0.54.3 packages before running
`ALTER EXTENSION pg_tide UPDATE TO '0.54.3';`. Retry on a pre-commit failure;
after commit restore the pre-upgrade database and matching binaries if
rollback is needed. There is no down migration. The new reader API objects
are extension-owned, and installation neither creates cluster roles nor
grants access to the protocol-v2 admission role. Existing ownership records
and legacy reader grants are unchanged. The new relay version still uses the
legacy reader interface; it does not activate database admission. Keep the
role unprovisioned for production until reviewed relay wiring and deployment
verification are complete. The maintenance API remains explicitly invoked,
quiesced-only, dry-run by default. Automatic reclamation remains disabled.

### Patch upgrade from 0.54.3 (opt-in reader routing)

Version 0.54.4 adds server-bounded range reads and outbox-checked group
read/acknowledge APIs. Stop all publishers, live relays and replay before
upgrading; install matching packages and run
`ALTER EXTENSION pg_tide UPDATE TO '0.54.4';`. The migration grants no reader
access. Restore the pre-upgrade backup and matching binaries for rollback
once committed. No online or automatic reclamation is enabled.

The default relay continues the legacy reader protocol. In disposable
verification deployments only, the global `--claim-check-admission` flag
selects the restricted SQL APIs for daemon reads, group acknowledgements,
`replay execute` and `replay preview`. Use a real restricted login with
explicit API and necessary metadata privileges, not a privileged login or
`SET ROLE`. The daemon checks admission before startup and each source
checks it again; no legacy fallback is attempted. Batches are capped at
1000, admitted group visibility must satisfy the server's 1–300 second
limit, and group IDs must match the configured outbox. Admitted replay
materializes only rows within the requested range and does not update the
live checkpoint. Raw-table lag sampling is omitted in this mode.

For a disposable admitted relay, the following metadata ACLs are sufficient
for status updates and receipts without granting full status or receipt reads.
Provision the role membership, API execution, catalog visibility and offset
access separately for the deployment's authorized tenant. Admitted mode does
not run automatic pipeline resume; re-enable paused pipelines through the
administrative SQL API.

```sql
GRANT SELECT (relay_group_id, pipeline_id, direction, tenant_name, owner_acquired_at),
      INSERT (relay_group_id, pipeline_id, direction, tenant_name, owner_token,
              owner_acquired_at, last_owner_heartbeat, last_state_update_at),
      UPDATE (owner_token, owner_acquired_at, last_owner_heartbeat,
              last_checkpoint_success_at, last_state_update_at, last_error_code,
              last_error_component, last_error_class, last_error_at, retry_state)
ON tide.relay_runtime_status TO tide_claim_check_reader_v2;

GRANT INSERT (pipeline_name, outbox_name, message_id, dedup_key, sink_type, tenant_name)
ON tide.relay_delivery_receipts TO tide_claim_check_reader_v2;
GRANT USAGE ON SEQUENCE tide.relay_delivery_receipts_id_seq
TO tide_claim_check_reader_v2;
```

The build probe still reports protocol 1 (the default legacy reader's fence
and cancellation capability); it is not evidence that a deployment has
selected or enforced admission. Metadata ACL review, credentials and old
session drain, group mapping and lease behavior, mixed-binary deployment
and independent verification remain necessary. Do not use the flag or grant
its role for production online reclamation while #94 is open.
