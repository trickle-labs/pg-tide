#!/usr/bin/env python3
"""Regression coverage for the offline claim-check reader inventory gate."""

from __future__ import annotations

import copy
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from check_claim_check_reader_gate import GateError, check_inventory, read_document

DIGEST = "a" * 64
OTHER = "b" * 64
APPROVALS = {"schema_version": 1, "artifacts": [{"sha256": DIGEST, "protocol": 1}]}
INVENTORY = {
    "schema_version": 1,
    "complete": True,
    "readers": [
        {"id": "live-deployment", "kind": "live", "sha256": DIGEST, "protocol": 1},
        {"id": "replay-job", "kind": "replay", "sha256": DIGEST, "protocol": 1},
    ],
}


class ReaderGateTests(unittest.TestCase):
    def test_reviewed_compatible_inventory(self):
        self.assertEqual(check_inventory(INVENTORY, APPROVALS), 2)

    def test_mixed_legacy_unknown_and_unreviewed_artifacts(self):
        for field, value in (
            ("protocol", 0),
            ("protocol", 2),
            ("protocol", None),
            ("protocol", True),
            ("sha256", OTHER),
            ("sha256", "0.54.2"),
            ("kind", "external"),
        ):
            with self.subTest(field=field, value=value):
                inventory = copy.deepcopy(INVENTORY)
                inventory["readers"][1][field] = value
                with self.assertRaises(GateError):
                    check_inventory(inventory, APPROVALS)

    def test_incomplete_and_missing_evidence(self):
        for changes in (
            {"complete": False},
            {"complete": 1},
            {"readers": []},
            {"schema_version": 2},
        ):
            with self.subTest(changes=changes), self.assertRaises(GateError):
                check_inventory(dict(INVENTORY, **changes), APPROVALS)
        inventory = copy.deepcopy(INVENTORY)
        del inventory["readers"][0]["protocol"]
        with self.assertRaises(GateError):
            check_inventory(inventory, APPROVALS)
        with self.assertRaises(GateError):
            check_inventory(INVENTORY, {"schema_version": 1, "artifacts": []})

    def test_duplicate_id_and_json_keys(self):
        inventory = copy.deepcopy(INVENTORY)
        inventory["readers"][1]["id"] = inventory["readers"][0]["id"]
        with self.assertRaises(GateError):
            check_inventory(inventory, APPROVALS)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "duplicate.json"
            path.write_text('{"schema_version":1,"schema_version":2}', encoding="utf-8")
            with self.assertRaises(GateError):
                read_document(path)

    def test_cli_never_authorizes_online_or_automatic_reclamation(self):
        script = Path(__file__).with_name("check_claim_check_reader_gate.py")
        with tempfile.TemporaryDirectory() as tmp:
            inventory = Path(tmp) / "inventory.json"
            approvals = Path(tmp) / "approvals.json"
            approvals.write_text(json.dumps(APPROVALS), encoding="utf-8")
            for complete in (True, False):
                inventory.write_text(
                    json.dumps(dict(INVENTORY, complete=complete)), encoding="utf-8"
                )
                process = subprocess.run(
                    [
                        sys.executable, str(script), "--inventory", str(inventory),
                        "--approved-artifacts", str(approvals),
                    ],
                    capture_output=True,
                    text=True,
                    check=False,
                )
                result = json.loads(process.stdout)
                self.assertEqual(process.returncode, 0 if complete else 1)
                self.assertIs(result["reader_inventory_compatible"], complete)
                self.assertIs(result["online_reclamation_allowed"], False)
                self.assertIs(result["automatic_reclamation_allowed"], False)
                self.assertEqual(result["maintenance_mode"], "quiesced-only")


if __name__ == "__main__":
    unittest.main()
