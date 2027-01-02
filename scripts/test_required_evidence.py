import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.dont_write_bytecode = True

import check_required_tests as check
import run_required_test as run
import test_extension_cleanroom as cleanroom


class RequiredEvidence(unittest.TestCase):
    def test_runner_does_not_create_source_tree_bytecode(self):
        self.assertTrue(run.sys.dont_write_bytecode)

    def test_cleanroom_result_replaces_container_file_without_following_temp_symlink(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp)
            path = output / "result.json"
            path.write_text('{"status":"old"}')
            path.chmod(0o444)
            target = output / "sentinel"
            target.write_text("untouched")
            symlink = output / "result.json.tmp"
            symlink.symlink_to(target)
            cleanroom.write_result(output, {"status": "passed"})
            self.assertEqual(json.loads(path.read_text()), {"status": "passed"})
            self.assertEqual(target.read_text(), "untouched")
            self.assertTrue(symlink.is_symlink())
            self.assertEqual(list(output.glob(".result.json.*")), [])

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
                    patch.object(check, "current_commit", return_value=None), \
                    patch.object(run, "git_value", return_value="a" * 40):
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
        snapshot = {"available": True, "dirty": False, "changed_paths": [], "added_paths": [],
                    "untracked_paths": [], "records": []}
        source_checkout = {stage: snapshot for stage in ("before_image_build", "after_image_build", "after_container")}
        valid = {"status": "passed", "exit_status": 0, "passed_tests": 2, "skipped_tests": 0,
                 "environment": {"commit": "a" * 40, "dirty": False, "image_id": "sha256:" + "b" * 64,
                                 "source_checkout": source_checkout},
                 "generated_artifacts": {"gitignored_paths": ["target/extension-cleanroom/run"]}}
        dirty = json.loads(json.dumps(valid))
        dirty["environment"]["dirty"] = True
        changed_after_build = json.loads(json.dumps(valid))
        changed_after_build["environment"]["source_checkout"]["after_image_build"].update(
            dirty=True, changed_paths=["src/generated.rs"]
        )
        missing_provenance = {**valid, "environment": {"commit": "a" * 40}}
        for data, expected in [("broken", 1), ("[]", 1),
                               (json.dumps(valid), 0), (json.dumps(dirty), 1),
                               (json.dumps(changed_after_build), 1),
                               (json.dumps(missing_provenance), 1),
                               ('{"status":"passed","exit_status":0,"passed_tests":1,"skipped_tests":1}', 1)]:
            self.exercise("extension-cleanroom",
                          f"""mkdir -p "$PG_TIDE_CLEANROOM_OUTPUT" && echo '{data}' > "$PG_TIDE_CLEANROOM_OUTPUT/result.json" """,
                          expected)

    def test_git_snapshot_records_source_paths_and_ignores_build_output(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            subprocess.run(["git", "init", "-q", str(root)], check=True)
            subprocess.run(["git", "-C", str(root), "config", "user.email", "test@example.invalid"], check=True)
            subprocess.run(["git", "-C", str(root), "config", "user.name", "Evidence Test"], check=True)
            (root / ".gitignore").write_text("/target/\n")
            (root / "changed file.txt").write_text("before\n")
            subprocess.run(["git", "-C", str(root), "add", "."], check=True)
            subprocess.run(["git", "-C", str(root), "commit", "-qm", "baseline"], check=True)

            (root / "target/extension-cleanroom").mkdir(parents=True)
            (root / "target/extension-cleanroom/result.json").write_text("generated")
            clean = cleanroom.git_snapshot(root)
            self.assertFalse(clean["dirty"])
            self.assertEqual(clean["untracked_paths"], [])

            (root / "changed file.txt").write_text("after\n")
            (root / "added file.txt").write_text("added\n")
            subprocess.run(["git", "-C", str(root), "add", "added file.txt"], check=True)
            (root / "untracked file.txt").write_text("untracked\n")
            dirty = cleanroom.git_snapshot(root)
            self.assertTrue(dirty["dirty"])
            self.assertEqual(dirty["changed_paths"], ["changed file.txt"])
            self.assertEqual(dirty["added_paths"], ["added file.txt"])
            self.assertEqual(dirty["untracked_paths"], ["untracked file.txt"])


if __name__ == "__main__":
    unittest.main()
