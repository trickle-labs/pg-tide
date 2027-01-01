# Repository scripts

These scripts support the commands and workflows that call them. Keep a
script only when its caller, contract, or procedure is listed here.

## Checks and generators

- `check_documentation.py`: validates executable documentation markers.
- `check_flake_registry.py`: validates the flake policy.
- `check_lifecycle_contract.py`: validates lifecycle policy and migrations.
- `check_observability.py`: validates dashboards, alerts, and runbooks.
- `check_operational_budgets.py`: validates operational benchmark data.
- `check_pre_v1_baseline.py`: validates the pre-v1 baseline.
- `check_production_test_controls.sh`: validates production test controls.
- `check_release_artifacts.py`: validates release artifact policy.
- `check_required_tests.py`: validates required-test manifests and results.
- `check_repository_hygiene.py`: validates script ownership and repository hygiene.
- `check_security_contract.py`: validates security evidence contracts.
- `check_supply_chain.py`: validates dependency and advisory policy.
- `check_upgrade_completeness.sh`: validates extension migration packaging.
- `check_v1_artifacts.py`: validates frozen v1 artifacts.
- `check_v1_contracts.py`: validates frozen v1 contracts.
- `check_v1_surface.py`: validates the supported v1 surface.
- `generate_connector_surface.py`: generates connector documentation.
- `generate_operator_errors.py`: generates operator-error catalog outputs.
- `generate_pipeline_schema.sh`: generates the pipeline schema.
- `package_extension.sh`: packages the PostgreSQL extension.

## Test and evidence helpers

- `catalog_snapshot.py`: captures catalog evidence for integration tests.
- `run_quickstart_sql.py`: runs marked Quick Start SQL.
- `run_required_test.py`: records required-test execution evidence.
- `test_extension_cleanroom.py`: runs the packaged extension clean-room test.
- `test_evidence_regressions.py`: exercises synthetic execution records and
  rejects diagnostic-only performance samples.

### Required Cargo test evidence

Run the exact command from `tests/required-tests.toml` through
`python3 scripts/run_required_test.py TEST_ID` and validate its record with
`python3 scripts/check_required_tests.py --check-results target/required-tests --ids TEST_ID`.
The designated CI job retains the JSON and command log even when a test fails.
A passing record needs a zero exit status and at least one executed test (or
the inventory minimum), without unexpected ignored tests. CI records the commit,
workflow run and attempt. Filtered tests are recorded separately from ignored
tests. The broad core suite explicitly filters service-only public API tests
and operational benchmarks, which have their own jobs. Its total is an aggregate;
dedicated test IDs are still required to prove their targets ran.

The crash-test ID selects one test with test-only failpoints enabled. Ordinary
public API and release builds retain the production feature profiles. The
synthetic regression fixtures are never candidate evidence.

## Independent operator drills

Run `python3 scripts/check_drill_evidence.py COMMIT ARTIFACT_SHA256 --template > candidate.json`
at the candidate checkout. Supply the full commit and lowercase SHA-256 digest of the
tested package. Preserve the historical release records. Start with a clean checkout,
install the packaged CLI and deliver the first event before exercising the runbooks.
Prioritize cleanup and disk growth, DLQ recovery, lag, restore and rollback.

For each pending row record both GitHub logins, ISO date, specific observation,
sanitized HTTPS evidence link and raw evidence SHA-256. Record undocumented steps
as a list, empty when none. Keep failures in the evidence history and link the
correction and independent rerun before changing the outcome to `passed`.
Operations and release management each supply a decision object containing
`by`, `decision`, `commit`, `artifact_sha256` and `evidence`. Both must be approved.

Run `python3 scripts/check_drill_evidence.py COMMIT ARTIFACT_SHA256 --record candidate.json`.
This checks structure and candidate consistency. Reviewers must still verify the
linked contents, digests, identities and actual outcomes. The fixtures in
`test_drill_evidence.py` never count as release evidence.
