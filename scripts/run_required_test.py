#!/usr/bin/env python3
"""Run one manifest command and retain a machine-readable execution record."""

from __future__ import annotations

import json
import os
import platform
import re
import subprocess
import sys
import tomllib
import uuid
from datetime import datetime, timezone
from pathlib import Path

# Importing the manifest helper must not dirty the checkout before provenance capture.
sys.dont_write_bytecode = True

from check_required_tests import MANIFEST, InventoryError, check_manifest, is_cargo_suite, load_manifest


ROOT = Path(__file__).resolve().parents[1]
REGISTRY = ROOT / "tests/flake-registry.toml"


def git_value(*args: str) -> str | None:
    try:
        return subprocess.run(
            ["git", *args], cwd=ROOT, check=True, capture_output=True, text=True
        ).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return None


def active_flake(test_id: str) -> dict[str, object] | None:
    try:
        with REGISTRY.open("rb") as handle:
            document = tomllib.load(handle)
    except (OSError, tomllib.TOMLDecodeError):
        return None
    for entry in document.get("flake", []):
        if entry.get("test_id") == test_id and entry.get("quarantine_status") == "active":
            return {
                "status": "active",
                "issue": entry.get("issue"),
                "owner": entry.get("owner"),
                "expires": entry.get("quarantine_expires"),
            }
    return None


def validate_cleanroom_provenance(result: dict[str, object], expected_commit: str | None) -> None:
    environment = result.get("environment")
    if not isinstance(environment, dict):
        raise ValueError("clean-room environment record is missing")
    if not expected_commit or environment.get("commit") != expected_commit:
        raise ValueError("clean-room commit does not match the tested checkout")
    if environment.get("dirty") is not False:
        raise ValueError("clean-room source checkout was dirty or unknown")
    image_id = environment.get("image_id")
    if not isinstance(image_id, str) or not image_id.startswith("sha256:"):
        raise ValueError("clean-room image identity is missing")
    source_checkout = environment.get("source_checkout")
    if not isinstance(source_checkout, dict):
        raise ValueError("clean-room source path evidence is missing")
    for stage in ("before_image_build", "after_image_build", "after_container"):
        snapshot = source_checkout.get(stage)
        if not isinstance(snapshot, dict) or snapshot.get("available") is not True or snapshot.get("dirty") is not False:
            raise ValueError(f"clean-room source checkout was dirty or unknown at {stage}")
        if any(snapshot.get(key) != [] for key in ("changed_paths", "added_paths", "untracked_paths")):
            raise ValueError(f"clean-room source paths changed at {stage}")


def main() -> int:
    if len(sys.argv) < 2:
        print("usage: run_required_test.py TEST_ID [--output-dir PATH]", file=sys.stderr)
        return 2
    test_id = sys.argv[1]
    output_dir = ROOT / "target/required-tests"
    if "--output-dir" in sys.argv:
        index = sys.argv.index("--output-dir")
        try:
            output_dir = Path(sys.argv[index + 1])
        except IndexError:
            print("--output-dir requires a path", file=sys.stderr)
            return 2
        if not output_dir.is_absolute():
            output_dir = ROOT / output_dir

    try:
        rows = check_manifest(MANIFEST)
        document = load_manifest(MANIFEST)
    except InventoryError as error:
        print(f"required-test manifest invalid: {error}", file=sys.stderr)
        return 1
    row = next((entry for entry in rows if entry["id"] == test_id), None)
    if row is None:
        print(f"unknown required test: {test_id}", file=sys.stderr)
        return 2

    output_dir.mkdir(parents=True, exist_ok=True)
    log_path = output_dir / f"{test_id}.log"
    result_path = output_dir / f"{test_id}.json"
    # A command that cannot start must not leave a previous passing record.
    result_path.unlink(missing_ok=True)
    log_path.unlink(missing_ok=True)
    started = datetime.now(timezone.utc)
    command = row["command"]
    env = os.environ.copy()
    nested_result = None
    if test_id == "extension-cleanroom":
        folder = ROOT / "target/extension-cleanroom" / uuid.uuid4().hex
        env["PG_TIDE_CLEANROOM_OUTPUT"] = str(folder)
        nested_result = folder / "result.json"
    process = subprocess.Popen(
        ["bash", "-euo", "pipefail", "-c", command],
        cwd=ROOT,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )
    with log_path.open("w", encoding="utf-8") as log_file:
        assert process.stdout is not None
        for line in process.stdout:
            print(line, end="")
            log_file.write(line)
    process.stdout.close()
    return_code = process.wait()
    log = log_path.read_text(encoding="utf-8", errors="replace")
    nested = {}
    skipped = 0
    executed = None
    filtered = None
    if nested_result is not None:
        try:
            nested = json.loads(nested_result.read_text())
            if not isinstance(nested, dict):
                raise ValueError("expected an object")
            skipped = nested.get("skipped_tests")
            executed = nested.get("passed_tests")
            if (nested.get("status") != "passed" or type(nested.get("exit_status")) is not int
                    or nested["exit_status"] != 0 or type(skipped) is not int or skipped < 0
                    or type(executed) is not int or executed < 1):
                raise ValueError("invalid or unsuccessful cleanroom result")
            validate_cleanroom_provenance(nested, git_value("rev-parse", "HEAD"))
        except (OSError, ValueError) as error:
            nested = {"first_failure": str(error)}
            return_code = return_code or 1
    elif is_cargo_suite(row):
        plain = re.sub(r"\x1b\[[0-9;]*m", "", log)
        counts = re.findall(
            r"^test result: ok\. (\d+) passed; 0 failed; (\d+) ignored\b"
            r"(?:; \d+ measured; (\d+) filtered out)?", plain, re.MULTILINE
        )
        executed = sum(int(passed) for passed, _, _ in counts)
        skipped = sum(int(ignored) for _, ignored, _ in counts)
        filtered = sum(int(filtered or 0) for _, _, filtered in counts)
        minimum = row.get("min_executed_tests", 1)
        if executed < minimum:
            nested["first_failure"] = f"Expected at least {minimum} matching Rust test(s)"
            return_code = return_code or 1
    if row["blocking"] and skipped:
        return_code = return_code or 1
    first_failure = nested.get("first_failure")
    if not isinstance(first_failure, str) or not first_failure:
        first_failure = next(
            (line.strip() for line in log.splitlines() if re.search(r"FAILED|panicked at|^error:", line)),
            None,
        )
    result = {
        "schema_version": 1,
        "id": test_id,
        "manifest_version": document["inventory_version"],
        "status": "passed" if return_code == 0 else "failed",
        "exit_status": return_code,
        "commit": git_value("rev-parse", "HEAD"),
        "command": command,
        "job": os.environ.get("GITHUB_JOB", row["ci_job"]),
        "workflow_run_id": os.environ.get("GITHUB_RUN_ID"),
        "workflow_run_attempt": os.environ.get("GITHUB_RUN_ATTEMPT"),
        "started_at": started.isoformat(),
        "completed_at": datetime.now(timezone.utc).isoformat(),
        "skipped_tests": skipped,
        "executed_tests": executed,
        "filtered_tests": filtered,
        "first_failure": first_failure,
        "retry_count": 0,
        "flake_disposition": active_flake(test_id),
        "environment": {
            "python": platform.python_version(),
            "platform": platform.platform(),
            "architecture": platform.machine(),
        },
        "artifacts": [str(log_path.relative_to(ROOT))],
    }
    if nested_result is not None and nested_result.is_file():
        result["artifacts"].append(str(nested_result.relative_to(ROOT)))
    staging = result_path.with_suffix(".json.tmp")
    staging.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    staging.replace(result_path)
    return return_code


if __name__ == "__main__":
    raise SystemExit(main())
