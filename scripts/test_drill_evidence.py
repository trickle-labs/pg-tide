import unittest
from check_drill_evidence import template, validate


class Evidence(unittest.TestCase):
    def setUp(self):
        self.commit, self.digest = "a" * 40, "b" * 64
        self.record = template(self.commit, self.digest)
        self.rows = self.record["drills"]

    def check(self):
        validate(self.record, self.commit, self.digest)

    def test_pending_inventory(self):
        self.assertEqual(len(self.rows), 20)
        with self.assertRaises(ValueError):
            self.check()

    def test_candidate(self):
        for row in self.rows:
            row.update(author="writer", reviewer="operator", outcome="passed",
                       date="2026-01-01", observation="fixture only", undocumented_steps=[],
                       evidence="https://example.invalid/" + row["id"], evidence_sha256="c"*64)
        for role in ("operations", "release_manager"):
            self.record[role] = dict(decision="approved", by=role.replace("_", "-"),
                                     evidence="https://example.invalid/fixture",
                                     commit=self.commit, artifact_sha256=self.digest)
        self.check()
        for key, value in [("id", self.rows[1]["id"]), ("commit", "d"*40),
                           ("reviewer", "@Writer"), ("outcome", "failed"),
                           ("artifact_sha256", "e"*64), ("undocumented_steps", ["extra command"]),
                           ("evidence_sha256", ""), ("evidence", None)]:
            with self.subTest(key=key):
                old = self.rows[0][key]
                self.rows[0][key] = value
                with self.assertRaises(ValueError):
                    self.check()
                self.rows[0][key] = old
        self.record["operations"] = None
        with self.assertRaises(ValueError):
            self.check()


if __name__ == "__main__":
    unittest.main()
