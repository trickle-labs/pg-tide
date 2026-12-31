from pathlib import Path
import subprocess
import tempfile
import tomllib
import unittest

from compare_profiles import compare
from check_operational_budgets import BudgetError, validate_run


class ProfileTests(unittest.TestCase):
    def test_all_reports_even_when_first_input_missing(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            seen = []

            def simulate(args, **kwargs):
                profile = args[args.index("--profile") + 1]
                seen.append(profile)
                self.assertEqual([args[i + 1] for i, v in enumerate(args) if v == "--result"],
                                 [str(root / f"{profile}-{i}.json") for i in range(1, 4)])
                if len(seen) == 1:
                    return subprocess.CompletedProcess(args, 1, stderr="missing")
                Path(args[args.index("--report") + 1]).write_text("{}")
                return subprocess.CompletedProcess(args, 0)

            self.assertEqual(compare(root, simulate), 1)
            self.assertEqual(len(set(seen)), 17)
            self.assertEqual(len(list((root / "comparisons").glob("*.json"))), 17)
            self.assertEqual(compare(root, simulate), 0)

    def test_diagnostics_are_not_qualification(self):
        validate_run({"correctness": {"status": "passed"}}, "fixture")
        with self.assertRaises(BudgetError):
            validate_run({"missing_probe": ["shutdown"]}, "fixture")

    def test_job(self):
        manifest = tomllib.loads(Path("tests/required-tests.toml").read_text())
        rows = [row for group in manifest.values() if isinstance(group, list)
                for row in group if isinstance(row, dict) and row.get("id") == "operational-reference-scheduled"]
        self.assertEqual([r["ci_job"] for r in rows], ["reference-aggregate"])


if __name__ == "__main__":
    unittest.main()
