import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import check_required_tests as check
import run_required_test as run


class RequiredEvidence(unittest.TestCase):
    def exercise(self, name, command, expected):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            stale = root / "target/extension-cleanroom/result.json"
            stale.parent.mkdir(parents=True)
            stale.write_text('{"status":"passed","skipped_tests":0}')
            row = next(r for r in check.check_manifest(check.MANIFEST) if r["id"] == name)
            row["command"] = command
            with patch.object(run, "ROOT", root), patch.object(run, "check_manifest", return_value=[row]), \
                    patch("sys.argv", ["run", name]), patch.dict(os.environ, GITHUB_JOB=row["ci_job"]), \
                    patch.object(check, "current_commit", return_value=None):
                self.assertEqual(run.main(), expected)
                directory = root / "target/required-tests"
                path = directory / f"{name}.json"
                result = json.loads(path.read_text())
                if expected:
                    self.assertEqual(result["status"], "failed")
                else:
                    check.check_results([row], directory, [name])
                result.update(status="passed", exit_status=127)
                path.write_text(json.dumps(result))
                with self.assertRaises(check.InventoryError):
                    check.check_results([row], directory, [name])

    def test_stale(self):
        self.exercise("relay-unit-pr", "exit 127", 127)
        self.exercise("relay-unit-pr", "true", 0)
        self.exercise("extension-cleanroom", "true", 1)

    def test_filters(self):
        for count, ignored, expected in [(0, 0, 1), (0, 1, 1), (2, 0, 0)]:
            self.exercise("support-bundle-pr",
                          f"echo 'test result: ok. {count} passed; 0 failed; {ignored} ignored'", expected)

    def test_cleanroom(self):
        for data, expected in [("broken", 1), ("[]", 1),
                               ('{"status":"passed","exit_status":0,"passed_tests":2,"skipped_tests":0}', 0),
                               ('{"status":"passed","exit_status":0,"passed_tests":1,"skipped_tests":1}', 1)]:
            self.exercise("extension-cleanroom",
                          f"""mkdir -p "$PG_TIDE_CLEANROOM_OUTPUT" && echo '{data}' > "$PG_TIDE_CLEANROOM_OUTPUT/result.json" """,
                          expected)


if __name__ == "__main__":
    unittest.main()
