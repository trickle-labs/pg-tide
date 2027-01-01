# Issue #94 — versioned claim-check ownership
       
The 0.54.1 to 0.54.2 migration packages the verified ownership registry and
explicitly invoked maintenance function. It depends on PR #93, which removes
per-consumer unlinking, and PR #95, which exercises the review candidate.
The historical candidate.sql is not used in the installed regression.
Automatic reclamation is not enabled.

## Proposed invariant

Only the supported large-publish path can create an ownership record. The
allocation, object marker, outbox insertion and registry insertion are one
transaction. The registry is private; neither an OID in a payload nor a
matching outbox name confers ownership. Existing objects are never adopted.
All retained canonical outbox rows (including references outside the original
outbox) conservatively block deletion. The decimal-reference index supports
the bounded scan, including leading zero or plus spellings accepted by the
relay. A missing object or mismatched owner or marker is reported, not
unlinked. An object with an unrelated OID is not considered at all.

The row sweep continues to reconcile consumer groups, offsets and leases;
the candidate does not substitute a separate checkpoint decision. The
existing bounded replay test in #93 verifies the retained object can be
decoded after a live acknowledgement.

## Verification operation and limits

The installed maintenance function is invoker-rights and restricted to the registry owner.
It defaults to dry-run and accepts at most 100 entries per invocation.
Results include examined, referenced, missing, mismatched, eligible,
reclaimed, reclaimed_bytes (logical serialized bytes, not on-disk heap size),
and next_oid. The cursor is the last examined OID; restart from zero for
a new pass. Do not interpret a single page as the full inventory. Missing
and mismatched records remain for review.

The candidate requires **complete quiescence** of publishers, relays, replay
and any independent large-object access for destructive execution; the
explicit confirmation is not an automatic detector. Use a fresh read
committed transaction, one bounded batch per commit, and a statement timeout.
The nonblocking relation locks prevent competing table changes. The proposed
relay reader synchronization retains the canonical relation's AccessShare lock
and per-outbox transaction fence from selection through claim-check decoding
for live polling, bounded replay and consumer-group polling. It commits
before sink delivery, rolls back on decode failure, and rejects a consumer
lease that has expired during decoding. An installed-extension regression
pauses the actual large-object read and checks maintenance contention,
successful decoding, lease expiration rollback and retry.

The cancellation-safety follow-up arms a rollback guard before beginning
the transaction. A cancelled poll queues rollback on the same session
before later sequential session work can be submitted. Read statements
are capped at 30 seconds (a stricter existing session timeout is preserved);
this bounds a blocked server statement, not total batch execution time.
The coordinator drops the worker future before further status work and
does not write status through a lost ownership session. A commit already
submitted at cancellation may succeed; no delivery checkpoint is emitted,
and a committed group lease can expire normally. Callers must not issue
concurrent unrelated statements on the source session.

The installed PostgreSQL regression aborts a task blocked on the advisory
fence and on the actual large-object read, retains and reuses its session,
checks rollback and timeouts, and verifies group takeover and same-session
retry after a decode error.

This is a verification candidate, not approval for online reclamation.
Already-running and mixed-version relay binaries that select and decode in
separate transactions do not participate in the new fence; independently
implemented readers may also bypass it. Complete quiescence remains required
until independent verification and a versioned deployment compatibility gate
are complete. The maintenance function and its defaults are unchanged. Never incorporate it into periodic
retention or acknowledge paths. Independent privileged mutation of object
ownership or metadata is outside the supported maintenance contract.

On interruption before commit, both object and registry remain; after commit,
repeating a batch does not remove anything twice. Logical dump/restore must
include the registry, large objects, markers and roles/ownership; partial
restore or owner remapping must fail closed and be investigated. The registry is registered for extension configuration dumps; restored tests must not reapply migration SQL. Do not infer old ownership from
payloads or manually garbage-collect unverified objects.

## Evidence and review gates

The installed PostgreSQL 18 CI job executes
`scripts/test_claim_check_review_pg18.sh` in a private, disposable cluster.
It installs the verified 0.54.1 predecessor, upgrades through 0.54.2 to 0.54.3, and compares behavior against a fresh 0.54.3 install. It checks the configuration dump registration and publisher/relay ACLs, a legacy unowned object, an unrelated object, atomic publish,
two-group retention, cross-outbox reference protection, dry run, argument
validation, marker mismatch, rollback, crash before and after commit, logical
restore, exact surviving objects and logical storage delta. The #93 public
API E2E separately verifies real relay/replay behavior.

The mixed-version candidate adds a separate build-level reader protocol and
an offline artifact inventory preflight (see the version compatibility
reference). It rejects unreviewed, legacy and unknown reader paths but never
authorizes online or automatic reclamation, even for a passing inventory.
It does not discover unknown sessions or prevent older binaries from joining;
database-enforced admission and an actual mixed-binary deployment regression
remain required.

## Versioned database reader admission (0.54.3)

The historical `reader-admission-candidate.sql` is retained for provenance;
never apply it manually. The 0.54.2 → 0.54.3 extension migration packages the
reviewed SQL in the fresh-install and upgrade paths. Installation is
transactional and does not create cluster roles, enable admission, revoke
legacy credentials, or change reclamation. Initial EXECUTE is owner-only,
including when owner default privileges would otherwise grant it.

The source review of #100 (separate from independent external review)
identified packaging and privilege-boundary requirements:
- The migration must succeed without a pre-existing admission role and
  must not opt a pre-existing role into the API automatically.
- The definer must still own the registry. The admission login and role
  cannot have schema CREATE, direct registry access, raw canonical
  table/partition access or the legacy poll/ack functions.
- Private helpers remain invoker-rights; the only admitted entry points
  return materialized payloads and bind group leases to the authenticated login.
- The current registry lacks per-outbox authorization; scope remains global
  trusted readers, not tenant isolation. Unowned legacy objects fail closed.
- Byte/time budgets, trusted publisher semantics, external privileges, role
  lifecycle and credential drain must be reviewed before online enablement.

The installed regression verifies no-role fresh install and upgrade, migration
rollback before commit, matching installed catalogs, extension membership,
owner-only ACLs, and upgrade with a pre-existing role and default EXECUTE
grants. The disposable fixture explicitly provisions the role and its three
API grants, verifies an existing owned payload from 0.54.2 is readable, and
checks denied legacy/raw access, invalid role membership, registry/schema
privileges, cross-login acknowledgement, marker and reference errors,
maintenance contention, lease rollback and API revocation. The previous
ownership, logical restore and crash regressions are retained.

At v0.54.3, the relay still used its legacy interface. These SQL APIs were
then an opt-in foundation, not a production enablement signal. No automatic
cleanup schedule was introduced.

Gates recorded before v0.54.4 (superseded by the current checkpoint below):
- Hosted test results, including #93 real sink crash/replay evidence.
- An independently reviewed cross-reader synchronization design, including
  mixed-version relays and lease expiry during decode.
- Successful hosted execution of the versioned migration and its ACL and upgrade/restore tests.
- Production lock/time/byte budgets at realistic table and object sizes,
  observability and recovery runbook review; no automatic reclamation.
- Independent Extension clean room and Security workflows.

Those historical gates are re-evaluated in the current checkpoint below.

## Opt-in relay routing (0.54.4)

The adjacent migration adds server-bounded range and outbox-checked group
APIs without touching previous migration files. The installed regression
checks extension ownership, fresh/upgrade parity, rollback, default ACLs,
bounded reads with an invalid out-of-range pointer and group mapping.
The dedicated NATS E2E runs the actual relay using a restricted test login,
checks materialized application data, a live checkpoint, group acknowledgement,
bounded replay, replay preview and cancellation on a retained connection. The
default relay remains legacy; the flag is opt-in. No role or reclamation is
activated by installation.

## Independent verification checkpoint — v0.54.4

Starting main: `875d19539d3cecca5234fb6ee90bce17cefa291c`. Issue #94 remains
open. Two Extension clean room runs passed 56 tests with no skips on this exact
SHA ([first](https://github.com/trickle-labs/pg-tide/actions/runs/53204824378),
[rerun](https://github.com/trickle-labs/pg-tide/actions/runs/53212919654)). Both
artifact records say `environment.dirty=true`; neither records changed paths.
The test results are green, but these artifacts do not establish that the
source checkout was clean. Security passed all seven jobs on this exact SHA.
Main CI, Lifecycle and Documentation
also passed ([CI](https://github.com/trickle-labs/pg-tide/actions/runs/53203827325),
[Lifecycle](https://github.com/trickle-labs/pg-tide/actions/runs/53203827267),
[Documentation](https://github.com/trickle-labs/pg-tide/actions/runs/53203827279),
[Extension clean room](https://github.com/trickle-labs/pg-tide/actions/runs/53204824378),
[Security](https://github.com/trickle-labs/pg-tide/actions/runs/53204827418)).

| #94 acceptance criterion | Reproducible check | Evidence and current result |
|---|---|---|
| Durable ownership/reference tracking across upgrade and restore | `scripts/test_claim_check_review_pg18.sh`, `tests/claim-check/fixture.sql`, `tests/claim-check/verify.sql` | Passed in the installed PG18 lifecycle job and local PG18.7 rerun: 0.54.1→0.54.4 upgrade, fresh install parity, logical restore, legacy object exclusion, ownership registry and ACL checks. |
| Reclaim only after retained references are reconciled; bounded, idempotent recovery | Same fixture and verification SQL | Passed: two group offsets, retained and cross-outbox references, dry run, invalid limits, marker mismatch, rollback, crash before commit, restart after commit, repeated reclaim and exact survivors. Destructive calls remain explicitly quiesced-only. |
| Live groups, bounded replay/preview, invalid inputs and interruption windows | `admitted_reader_live_and_bounded_replay` and `claim_check_cancelled_reader_releases_transaction` in `pg-tide-relay/tests/public_api_outbox_to_nats_e2e.rs` | Main v0.54.4 E2E passed on PR #102. It covers actual relay delivery, two consumer groups, bounded replay and preview, cancellation, retained-session reuse and exact checkpoints. The restricted-observability fix is in [PR #103](https://github.com/trickle-labs/pg-tide/pull/103); all hosted checks passed, including restricted-login NATS E2E and Security. |
| Observability, cleanup permissions, storage budgets and recovery guidance | Restricted-role E2E, local PG18.7 runs below, this guide and `docs/src/operations/maintenance.md` | Metadata grants and status/receipt visibility are covered by PR #103. Synthetic storage and recovery pass. Production-scale budgets and an independent maintainer review remain open. |

### Restricted-reader and deployment evidence

On disposable PostgreSQL 18.7, the v0.54.4 binary delivered under a real
login with admission enabled, column-level runtime-status permissions and
insert-only receipt permissions. The login could not read outbox payloads or
select whole status/receipt tables. Owner heartbeat, receipt, health, offset
and checkpoint timestamp were visible to the operator. The pre-fix main
v0.54.4 binary also delivered with the default legacy path, which is the
verified rollback for the no-schema-change runtime fix; it reproduced the old
runtime-status warning. PR #103 passed 50 checks with no failures; one
deployment-only job was skipped because publication was not authorized.

A locally built v0.54.3 binary from commit
`a2998d2186236f217e09d9677542476c99aae3b0` was rejected by the v0.54.4
extension compatibility gate with `PGTIDE_EXTENSION_VERSION_INCOMPATIBLE`.
The current v0.54.4 binary delivered in both legacy-default and opt-in
admitted modes. For credential rotation, the fixture disabled the old login,
terminated its sessions, then restarted the same relay group under a
replacement login and observed the next event. The v0.54.3 executable was
built from source because no v0.54.3 release asset was available.

Rollback to the pre-fix v0.54.4 binary needs no extension downgrade and was
verified. Rollback to a matching pre-0.54.4 extension is not verified on PG18:
the locally built v0.54.3 package’s relay catalog policy errored when
`pg_tide_admin` was absent, and PostgreSQL 18 rejects creation of that reserved
`pg_` role. Do not treat extension downgrade as an available recovery path
until a matching package is independently validated.

### Storage evidence and operating limits

In a quiesced disposable PG18.7 database, one high-entropy claim-check payload
had 8,388,620 logical bytes and made `pg_largeobject` 11,190,272 bytes. A
committed bounded reclaim removed the owned object and registry row but left
the relation size unchanged. `VACUUM` then reduced it to 8,192 bytes; the
unrelated large object survived. This confirms that logical reclaimed bytes
and immediate physical disk reduction are different measurements.

This single synthetic object is not a production capacity budget. No
production payload distribution, outage window, WAL allowance, vacuum
headroom, lock-time limit or disk threshold has been approved. Keep automatic
and online reclamation disabled and use only fully quiesced, explicitly
approved maintenance. Issue #94 remains open pending independent review,
workload-derived budgets and resolution of the older-extension rollback gap.
