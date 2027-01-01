"""Test the expiration boundary without changing the host clock."""
import datetime as dt
import io
import unittest
from unittest.mock import patch

import check_supply_chain as policy


class Expiration(unittest.TestCase):
    def test_boundary(self):
        entry = dict.fromkeys(("advisory", "package", "owner", "reason", "removal_condition"), "fixture")
        entry.update(opened="2026-12-01", expires="2026-12-31", production_reachable=False)
        with patch.object(policy.tomllib, "loads", return_value={"exception": [entry]}):
            with patch("sys.stderr", new_callable=io.StringIO) as err:
                policy.validate_exceptions(dt.date(2026, 12, 31))
                self.assertIn("expires", err.getvalue())
            with self.assertRaisesRegex(SystemExit, "expired"):
                policy.validate_exceptions(dt.date(2027, 1, 1))
            entry["expires"] = "invalid"
            with self.assertRaisesRegex(SystemExit, "invalid expiry"):
                policy.validate_exceptions(dt.date(2026, 12, 31))


if __name__ == "__main__":
    unittest.main()
