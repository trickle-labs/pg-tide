# Version compatibility

The v0.54.2 lifecycle policy is the machine-readable source of truth:
[`lifecycle-compatibility-v1.json`](../../../schemas/lifecycle-compatibility-v1.json).
The checker compares this matrix with packaged migrations, required tests,
release controls, examples, evidence, and this page.

## Supported lifecycle matrix

<!-- BEGIN LIFECYCLE MATRIX -->
| Extension | Relay | Status | Required test |
|---|---|---|---|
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
