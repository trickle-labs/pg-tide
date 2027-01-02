"""Regression tests for required execution evidence and performance classification.

Run from the root of a trusted pg-tide checkout
    python3 scripts/test_evidence_regressions.py -v

A failure identifies an accepted negative fixture. No Rust commands run.
All results are temporary and synthetic. Never upload them as CI evidence.
"""
import contextlib
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch, Mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.dont_write_bytecode = True

import check_operational_budgets as budgets
import check_required_tests as inventory
import run_required_test as runner


def trial(row, passed, ignored, exit_code=0):
    """Pass a simulated Cargo process result through both real Python gates."""
    output = (f"test result: ok. {passed} passed; 0 failed; {ignored} ignored; "
              "0 measured; 0 filtered out; finished in 0.00s\n")
    process = Mock(stdout=io.StringIO(output))
    process.wait.return_value = exit_code
    name = row['id']
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        with (patch.object(runner, 'ROOT', root),
              patch.object(runner, 'git_value', return_value='a'*40),
              patch.object(inventory, 'current_commit', return_value='a'*40),
              patch.object(sys, 'argv', ['run_required_test.py', name]),
              patch.dict(os.environ, GITHUB_JOB=row['ci_job']),
              patch.object(runner, 'subprocess', Mock(Popen=Mock(return_value=process))),
              contextlib.redirect_stdout(io.StringIO())):
            result = runner.main()
            process.wait.assert_called_once()
            directory = root / 'target/required-tests'
            record = json.loads((directory / (name + '.json')).read_text())
            # A generator failure must not be the only defense. Recheck
            # zero-execution records marked successful via the reader alone.
            if passed < row.get('min_executed_tests', 1):
                synthetic = dict(record, status='passed', exit_status=0, executed_tests=passed, skipped_tests=0)
                (directory / (name + '.json')).write_text(json.dumps(synthetic))
            try:
                inventory.check_results([row], directory, [name])
            except inventory.InventoryError:
                accepted = False
            else:
                accepted = True
            return result, accepted, record


class Evidence(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rows = [r for r in inventory.check_manifest() if r['blocking']
                    and r['command'].startswith('cargo test ')]
        if not cls.rows:
            raise RuntimeError('No direct cargo test commands selected')

    def test_positive_control(self):
        for row in self.rows:
            with self.subTest(id=row['id']):
                code, accepted, _ = trial(row, row.get('min_executed_tests', 1), 0)
                self.assertEqual((code, accepted), (0, True))

    def test_nonzero_exit_control(self):
        for row in self.rows:
            with self.subTest(id=row['id']):
                code, accepted, _ = trial(row, 1, 0, 127)
                self.assertNotEqual(code, 0)
                self.assertFalse(accepted)

    def require_rejection(self, ignored):
        gaps = []
        for row in self.rows:
            code, accepted, record = trial(row, 0, ignored)
            if code == 0 or accepted:
                gaps.append(dict(id=row['id'], exit_code=code, reader_accepted_zero=accepted,
                                 executed=record['executed_tests'], skipped=record['skipped_tests']))
        if gaps:
            self.fail(f"{len(gaps)}/{len(self.rows)} accepted by at least one gate: "
                      + json.dumps(gaps))

    def test_no_matching_tests(self):
        self.require_rejection(0)

    def test_all_ignored(self):
        self.require_rejection(1)

    def test_unexpected_ignore_even_with_passes(self):
        for row in self.rows:
            with self.subTest(id=row['id']):
                code, accepted, record = trial(row, row.get('min_executed_tests', 1), 1)
                self.assertNotEqual(code, 0)
                self.assertFalse(accepted)
                self.assertEqual(record['skipped_tests'], 1)

    def test_expected_nats_count(self):
        row = next(r for r in self.rows if r['id'] == 'public-api-nats-pr')
        code, accepted, _ = trial(row, 1, 0)
        self.assertNotEqual(code, 0)
        self.assertFalse(accepted)

    def test_wrong_workflow_job(self):
        workflow = ("jobs:\n  intended:\n    steps:\n"
                    "  other:\n    steps:\n"
                    "      - run: python3 scripts/run_required_test.py example-pr\n")
        self.assertFalse(inventory.job_invokes_required_test(workflow, 'intended', 'example-pr'))
        self.assertTrue(inventory.job_invokes_required_test(workflow, 'other', 'example-pr'))
        self.assertFalse(inventory.job_invokes_required_test(workflow, 'other', 'example'))

    def test_stale_attempt_and_run(self):
        row = next(r for r in self.rows if r['id'] == 'delivery-model-pr')
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            with patch.dict(os.environ, GITHUB_RUN_ID='100', GITHUB_RUN_ATTEMPT='1'):
                _, accepted, record = trial(row, 1, 0)
                self.assertTrue(accepted)
            (root / f"{row['id']}.json").write_text(json.dumps(record))
            with patch.object(inventory, 'current_commit', return_value='a'*40):
                for run, attempt in [('100', '2'), ('101', '1')]:
                    with patch.dict(os.environ, GITHUB_RUN_ID=run, GITHUB_RUN_ATTEMPT=attempt):
                        with self.assertRaises(inventory.InventoryError):
                            inventory.check_results([row], root, [row['id']])


class Performance(unittest.TestCase):
    def setUp(self):
        self.config = budgets.read_toml(budgets.DEFAULT_BUDGETS)
        self.baseline = budgets.read_json(budgets.DEFAULT_BASELINE)
        self.sample = dict(profile='relay-core', environment=self.baseline['environment'],
                           metrics=self.baseline['metrics'], correctness={'status': 'passed'},
                           status='passed', metadata={'duration_seconds': 28800})

    def compare(self):
        return budgets.repeated_check(self.config, self.baseline, [self.sample],
                                      'release', 'relay-core')

    def test_missing_probe_control(self):
        self.sample.update(status='diagnostic', missing_probe=['shutdown'])
        code, report = self.compare()
        self.assertNotEqual(code, 0, report['classification'])

    def test_matched_numeric_control(self):
        code, report = self.compare()
        self.assertEqual(code, 0, report['classification'])

    def test_diagnostic_status_alone_disqualifies(self):
        # A future writer may emit numeric diagnostics without a missing_probe list.
        for status in ('diagnostic', 'non_qualifying'):
            self.sample['status'] = status
            code, report = self.compare()
            with self.subTest(status=status):
                self.assertNotEqual(code, 0, f"{status} accepted as {report['classification']}")


if __name__ == '__main__':
    unittest.main()
