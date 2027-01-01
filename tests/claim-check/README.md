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
It installs the verified 0.54.1 predecessor, upgrades to 0.54.2, and compares behavior against a fresh 0.54.2 install. It checks the configuration dump registration and publisher/relay ACLs, a legacy unowned object, an unrelated object, atomic publish,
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

## Database reader admission candidate

The isolated installed-extension regression additionally installs
`reader-admission-candidate.sql` in a separate disposable database (not in
the extension migration chain). Its protocol-v2 SQL entry points use a
dedicated, non-login admission role and restricted deployment login roles.
They materialize canonical row payloads, including registered claim-check
bytes, inside the same database transaction. They do not expose a general
privileged large-object accessor. Registry owner/marker checks reject
unregistered or mismatched references. The legacy raw table/large-object
and group polling interfaces are not granted to candidate readers. Group
lease consumer IDs are scoped to the authenticated login.

The regression creates distinct login sessions, demonstrates the old raw
read path, explicitly disables the old login and drains its existing test
session, and exercises the new SQL role. It checks denial of legacy/raw
access, unknown readers, direct object access, extra role memberships,
foreign lease acknowledgement, direct object grants, mismatched markers,
unregistered object references, maintenance contention during server-side LO
materialization, and rollback of an unsuccessful group read. It also confirms maintenance is
still dry-run by default.

This is a global trusted reader role, **not** tenant-specific authorization:
the ownership registry lacks original-outbox authorization metadata.
Existing unowned claim-checks deliberately fail closed and require a
separate upgrade/retention strategy. A real deployment must remove legacy
credentials and drain all old sessions, verify the full privilege graph and
external readers, and prevent old credentials being restored. No login
role is created or disabled on real databases by this candidate. The
current relay still uses the legacy interface; packaging and routing it
through these SQL APIs, mixed-binary deployment tests, and independent
review are outstanding. Passing the fixture does not authorize online or
automatic reclamation.

Remaining gates before production integration:
- Hosted test results, including #93 real sink crash/replay evidence.
- An independently reviewed cross-reader synchronization design, including
  mixed-version relays and lease expiry during decode.
- Successful hosted execution of the versioned migration and its ACL and upgrade/restore tests.
- Production lock/time/byte budgets at realistic table and object sizes,
  observability and recovery runbook review; no automatic reclamation.
- Independent Extension clean room and Security workflows.

The issue remains open until these gates are met.
