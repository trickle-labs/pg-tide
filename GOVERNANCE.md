# Governance

pg_tide uses lightweight, maintainer-led governance. The repository records
ownership in `connectors.toml`; all current connector owners and security
contacts are `@grove`.

## Roles

- **Maintainer:** steers scope, reviews changes, and resolves ordinary
  decisions.
- **Technical review session:** a separate review pass against an exact change
  revision. It can be AI-assisted; it records evidence and findings but does
  not approve a merge or count as independent human review.
- **Code owner:** reviews paths covered by [CODEOWNERS](.github/CODEOWNERS).
- **Connector owner:** maintains a connector's implementation, docs, evidence,
  and registry row.
- **Security contact:** receives private vulnerability reports and coordinates
  disclosure.
- **Independent human reviewer:** reviews a release candidate or high-risk
  production activation outside the primary author's area.
- **Release manager:** verifies release evidence and may be the maintainer,
  but cannot replace required independent approvals.

The maintainer may author and make the maintainer merge decision for a routine
change. That decision is not an independent review. An independent human
reviewer is a person other than the primary author, without a relevant
conflict; an AI system cannot fill this role.

## Solo-maintainer integration

The sole maintainer may integrate a pull request after reviewing the exact
diff, relevant test results, and successful required CI. Record an explicit
maintainer merge decision in the PR. Material changes must also receive a
separate technical review session after implementation, distinct from the
implementation session and against the exact PR head. Material changes include
public SQL or migrations, delivery or transaction semantics,
retention/reclamation, security boundaries, concurrency/recovery behavior,
supported configuration, and release policy.

The review record belongs in the PR and names the exact head SHA, review tool
or model, review date, scope, findings, and disposition. AI-assisted review is
advisory: it is not maintainer approval and must not be represented as human or
independent review. The maintainer reviews the diff and findings, verifies
required CI, and records an explicit maintainer merge decision. For a
self-authored PR, record that decision as a maintainer decision; do not
fabricate a GitHub approval or reviewer identity.

Configured GitHub branch protections and rulesets remain authoritative. The
maintainer must not bypass a required review or check. If a configured
protection cannot be satisfied by the available reviewers, the merge waits.

## High-risk production and release gates

Routine integration approval does not qualify a release or authorize
production activation. The five review disciplines in the
[release checklist](docs/src/operations/release-manager-checklist.md) remain
independent human reviews of the exact release candidate commit and artifact
digests, with separate release-manager approval. High-risk production
activation includes enabling automatic or online claim-check reclamation,
changing reader-admission defaults, and production changes to security or
destructive maintenance boundaries. Before enablement, an independent human
reviewer must approve the exact code commit, target environment, and activation
or configuration evidence (including configuration and artifact digests where
available); all findings must be dispositioned. A maintainer or release
manager other than the independent reviewer verifies the reviewer's identity,
lack of relevant conflict, and evidence match before enablement, and records
that verification separately. This verification is not a substitute for
independent approval. An
AI-assisted review session and the maintainer's approval cannot substitute for
either independent human review.

## Decisions and changes

Small bug fixes and documentation changes may be merged after the maintainer
reviews the exact diff and relevant tests and verifies required CI. Material
changes also require the separate technical review session described above.
Changes to public SQL, supported configuration, connector maturity, delivery
semantics, security boundaries, or release policy require a pull request that
states compatibility impact and links evidence. Significant design decisions
are recorded as an ADR under `docs/src/reference/`.

The release manager approves a release only when the
[release checklist](docs/src/operations/release-manager-checklist.md) is
complete, no P0/P1 issue remains, and independent review findings are
dispositioned. Material changes invalidate affected approvals until targeted
re-review is recorded.

## Ownership and conflicts

Owners should keep registry metadata, documentation, and evidence current. If
an owner becomes unavailable, open an issue describing the affected surface;
the maintainer may assign an interim owner or remove a support claim. Changes
with a personal, commercial, or security conflict must disclose it in the
pull request and be reviewed by someone without that conflict.

Governance changes require a PR, a separate technical review session, passing
required CI, and an explicit maintainer decision. Update this file, CODEOWNERS,
and affected process documentation. Existing release and production safety
requirements remain in force. If no owner is available, use the maintainer's
public GitHub handle for ordinary escalation and the private process in
[`SECURITY.md`](SECURITY.md) for vulnerabilities.
