# Issue #94 — claim-check ownership review
       
This is an **uninstalled verification candidate**, not a migration to run on
production. It intentionally does not change the extension version, public
SQL surface, release artifact, or automatic sweep. It depends on PR #93,
which removes per-consumer large-object unlinking. Review and hosted PG18
execution must precede versioned integration.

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

The test-only function is invoker-rights and private to the schema owner.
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
The nonblocking relation locks prevent competing table changes, but cannot
prove that an already-selected relay batch has finished decoding. Until a
versioned cross-client fence or equivalent invariant is verified, this is
not suitable for online reclamation. Never incorporate it into periodic
retention or acknowledge paths. Independent privileged mutation of object
ownership or metadata is outside the supported maintenance contract.

On interruption before commit, both object and registry remain; after commit,
repeating a batch does not remove anything twice. Logical dump/restore must
include the registry, large objects, markers and roles/ownership; partial
restore or owner remapping must fail closed and be investigated. The review
replacement of the extension function must be reapplied on a throwaway
restored database because it is not a versioned migration. For production
integration a new extension migration with config-dump registration and
upgrade/recovery evidence is required. Do not infer old ownership from
payloads or manually garbage-collect unverified objects.

## Evidence and review gates

The installed PostgreSQL 18 CI job executes
`scripts/test_claim_check_review_pg18.sh` in a private, disposable cluster.
It checks a legacy unowned object, an unrelated object, atomic publish,
two-group retention, cross-outbox reference protection, dry run, argument
validation, marker mismatch, rollback, crash before and after commit, logical
restore, exact surviving objects and logical storage delta. The #93 public
API E2E separately verifies real relay/replay behavior.

Remaining gates before production integration:
- Hosted test results, including #93 real sink crash/replay evidence.
- An independently reviewed cross-reader synchronization design, including
  mixed-version relays and lease expiry during decode.
- Versioned migration and extension config-dump registration, ACL and
  upgrade/restore tests using installed extension artifacts.
- Production lock/time/byte budgets at realistic table and object sizes,
  observability and recovery runbook review; no automatic reclamation.
- Independent Extension clean room and Security workflows.

The issue remains open until these gates are met.
