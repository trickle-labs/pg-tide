import json
import os
import subprocess
import unittest
from unittest.mock import patch

from check_release_blockers import main


@patch.dict(os.environ, GITHUB_REPOSITORY="example/test", GITHUB_REF_NAME="v0.54.0", TAG_SHA="abc")
class Blockers(unittest.TestCase):
    def test_pages(self):
        for name in ("priority/P0", "priority/P1", "release-blocking", "priority/P2"):
            row = {"number": 42, "labels": [{"name": name}]}
            pages = [[dict(row, pull_request={})], [row]]
            with patch("subprocess.check_output", return_value=json.dumps(pages)):
                if name == "priority/P2":
                    main()
                else:
                    with self.assertRaisesRegex(SystemExit, "42"):
                        main()

    def test_unknown_results(self):
        with patch("subprocess.check_output", return_value="[]"), self.assertRaises(ValueError):
            main()
        with patch("subprocess.check_output", side_effect=subprocess.CalledProcessError(1, "gh")):
            with self.assertRaises(subprocess.CalledProcessError):
                main()


if __name__ == "__main__":
    unittest.main()
