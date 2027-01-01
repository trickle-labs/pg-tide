#!/usr/bin/env python3
"""Offline, fail-closed inventory preflight; never authorizes online reclamation."""

from __future__ import annotations

import argparse
import json
import re
from pathlib import Path
from typing import Any

SCHEMA_VERSION = 1
READER_PROTOCOL = 1
SHA256 = re.compile(r"[0-9a-f]{64}")


class GateError(ValueError):
    pass


def object_without_duplicates(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise GateError("duplicate JSON key")
        result[key] = value
    return result


def read_document(path: Path) -> Any:
    return json.loads(
        path.read_text(encoding="utf-8"), object_pairs_hook=object_without_duplicates
    )


def require_fields(value: Any, fields: set[str], message: str) -> None:
    if not isinstance(value, dict) or set(value) != fields:
        raise GateError(message)


def require_version(value: Any, expected: int, message: str) -> None:
    if type(value) is not int or value != expected:
        raise GateError(message)


def require_digest(value: Any) -> None:
    if not isinstance(value, str) or SHA256.fullmatch(value) is None:
        raise GateError("missing or malformed artifact SHA-256")


def check_inventory(inventory: Any, approvals: Any) -> int:
    """Return the number of inventory paths checked, or reject the inventory."""
    require_fields(approvals, {"schema_version", "artifacts"}, "invalid approval document")
    require_version(approvals["schema_version"], SCHEMA_VERSION, "unknown approval schema")
    if not isinstance(approvals["artifacts"], list) or not approvals["artifacts"]:
        raise GateError("no reviewed artifacts")
    reviewed: set[str] = set()
    for artifact in approvals["artifacts"]:
        require_fields(artifact, {"sha256", "protocol"}, "invalid approved artifact")
        require_digest(artifact["sha256"])
        require_version(artifact["protocol"], READER_PROTOCOL, "unknown approved reader protocol")
        if artifact["sha256"] in reviewed:
            raise GateError("duplicate approved artifact")
        reviewed.add(artifact["sha256"])

    require_fields(
        inventory, {"schema_version", "complete", "readers"}, "invalid inventory document"
    )
    require_version(inventory["schema_version"], SCHEMA_VERSION, "unknown inventory schema")
    if inventory["complete"] is not True:
        raise GateError("reader inventory is not attested complete")
    if not isinstance(inventory["readers"], list) or not inventory["readers"]:
        raise GateError("empty or invalid reader inventory")

    identities: set[str] = set()
    for reader in inventory["readers"]:
        require_fields(reader, {"id", "kind", "sha256", "protocol"}, "invalid reader record")
        identity = reader["id"]
        if not isinstance(identity, str) or not identity.strip() or identity in identities:
            raise GateError("missing or duplicate reader identity")
        identities.add(identity)
        if reader["kind"] not in ("live", "replay"):
            raise GateError("external or unknown reader path is not supported")
        require_digest(reader["sha256"])
        require_version(reader["protocol"], READER_PROTOCOL, "legacy or unknown reader protocol")
        if reader["sha256"] not in reviewed:
            raise GateError("reader artifact has not been reviewed")
    return len(identities)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inventory", type=Path, required=True)
    parser.add_argument("--approved-artifacts", type=Path, required=True)
    args = parser.parse_args()

    # Even a complete, compatible inventory is an operator-supplied snapshot.
    # It neither discovers active sessions nor prevents a legacy client joining.
    result = {
        "schema_version": SCHEMA_VERSION,
        "required_reader_protocol": READER_PROTOCOL,
        "reader_inventory_compatible": False,
        "online_reclamation_allowed": False,
        "automatic_reclamation_allowed": False,
        "maintenance_mode": "quiesced-only",
    }
    try:
        result["checked_reader_count"] = check_inventory(
            read_document(args.inventory), read_document(args.approved_artifacts)
        )
    except GateError as error:
        result["reason"] = str(error)
        print(json.dumps(result, sort_keys=True))
        return 1
    except (OSError, UnicodeError, json.JSONDecodeError):
        result["reason"] = "inventory or artifact evidence cannot be read"
        print(json.dumps(result, sort_keys=True))
        return 1
    result["reader_inventory_compatible"] = True
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
