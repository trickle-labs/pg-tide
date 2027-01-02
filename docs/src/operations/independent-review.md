# Independent review

This policy applies to the five release disciplines in the release checklist
and to high-risk production activation. Routine integration uses the
solo-maintainer process in [`GOVERNANCE.md`](../../../GOVERNANCE.md): material
changes receive a separate technical review session, and the maintainer records
the merge decision after required CI passes. AI-assisted technical review is
advisory and cannot replace an independent human reviewer.

For a release, each reviewer must be a person other than the primary author,
without a relevant conflict, and must approve the exact candidate commit and
artifact digests. For high-risk production activation, the record names the
code commit, target environment, and activation or configuration evidence,
including configuration and artifact digests where available. The independent
reviewer must approve that evidence, and all findings must be dispositioned
before enablement. A maintainer or release manager other than the independent
reviewer verifies and records that the reviewer is a person other than the
primary author, has no relevant conflict, and reviewed evidence for the stated
target. This verification does not replace reviewer approval. The evidence
index records reviewer handle,
discipline, scope, date, findings, disposition, and reapproval. Structural CI
checks cannot establish that an identity is human or independent.

Required perspectives:

- PostgreSQL extension: SQL, transactions, privileges, SPI, locks, migrations,
  upgrade, and rollback;
- Rust async/concurrency: ownership, cancellation, retries, backpressure,
  shutdown, and races;
- delivery semantics: acknowledgements, checkpoints, duplicates, HA, and
  replay;
- security: ACLs, TLS, SSRF, secrets, dependencies, and disclosure;
- operations: install, health, metrics, alerts, capacity, runbooks, and
  rollback.

Re-review is required after changes to a frozen schema or rule, SQL
transaction/privilege behavior, checkpoint/retry/HA/shutdown behavior,
supported connector acknowledgement or deduplication, security handling, or
release artifacts. Documentation typos and evidence clarifications do not
invalidate unrelated approvals.

No P0/P1 finding may remain at release. Security details may stay private
during coordinated disclosure; the public index records blocker status and
disposition without sensitive content.
