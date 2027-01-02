#!/usr/bin/env python3
"""Build and run the authoritative PostgreSQL extension clean room."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
HARNESS = ROOT / "tests/extension-cleanroom"
DEFAULT_OUTPUT = ROOT / "target/extension-cleanroom"


def git_value(*args: str) -> str | None:
    try:
        return subprocess.run(
            ["git", *args], cwd=ROOT, check=True, capture_output=True, text=True
        ).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return None


def git_snapshot(root: Path = ROOT) -> dict[str, object]:
    try:
        status = subprocess.run(
            ["git", "status", "--porcelain=v1", "-z", "--untracked-files=all"],
            cwd=root,
            check=True,
            capture_output=True,
        ).stdout
    except (OSError, subprocess.CalledProcessError):
        return {"available": False, "dirty": None, "changed_paths": [], "added_paths": [], "untracked_paths": [], "records": []}

    changed: set[str] = set()
    added: set[str] = set()
    untracked: set[str] = set()
    records = []
    entries = status.split(b"\0")
    index = 0
    while index < len(entries):
        entry = entries[index]
        index += 1
        if not entry:
            continue
        code = entry[:2].decode("ascii")
        path = os.fsdecode(entry[3:])
        record: dict[str, str] = {"status": code, "path": path}
        if code == "??":
            untracked.add(path)
        elif "A" in code:
            added.add(path)
        else:
            changed.add(path)
        if "R" in code or "C" in code:
            if index < len(entries):
                previous_path = os.fsdecode(entries[index])
                index += 1
                record["previous_path"] = previous_path
                changed.add(previous_path)
        records.append(record)

    return {
        "available": True,
        "dirty": bool(records),
        "changed_paths": sorted(changed),
        "added_paths": sorted(added),
        "untracked_paths": sorted(untracked),
        "records": records,
    }


def generated_artifacts(output: Path, image_id: str | None) -> dict[str, object]:
    try:
        output_path = output.relative_to(ROOT).as_posix()
    except ValueError:
        output_path = "external-output-directory"
    return {"gitignored_paths": [output_path], "docker_image_id": image_id}


def write_result(output: Path, result: dict[str, object]) -> None:
    result_path = output / "result.json"
    with tempfile.NamedTemporaryFile(
        mode="w", encoding="utf-8", dir=output, prefix=".result.json.", delete=False
    ) as temporary_file:
        temporary_path = Path(temporary_file.name)
        temporary_file.write(json.dumps(result, indent=2) + "\n")
    try:
        temporary_path.replace(result_path)
    finally:
        temporary_path.unlink(missing_ok=True)


def write_failure(
    output: Path,
    status: str,
    message: str,
    image: str,
    source_checkout: dict[str, object],
    image_id: str | None = None,
) -> None:
    before = source_checkout.get("before_image_build", {})
    result = {
        "schema_version": 1,
        "status": status,
        "exit_status": 2,
        "first_failure": message,
        "environment": {
            "commit": git_value("rev-parse", "HEAD"),
            "dirty": before.get("dirty") if isinstance(before, dict) else None,
            "source_checkout": source_checkout,
            "image": image,
            "image_id": image_id,
        },
        "generated_artifacts": generated_artifacts(output, image_id),
        "completed_at": datetime.now(timezone.utc).isoformat(),
    }
    output.mkdir(parents=True, exist_ok=True)
    write_result(output, result)


def attach_source_evidence(output: Path, source_checkout: dict[str, object], image_id: str | None) -> bool:
    result_path = output / "result.json"
    try:
        result = json.loads(result_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return False
    environment = result.get("environment")
    if not isinstance(environment, dict):
        environment = {}
        result["environment"] = environment
    before = source_checkout.get("before_image_build", {})
    environment["dirty"] = before.get("dirty") if isinstance(before, dict) else None
    environment["source_checkout"] = source_checkout
    environment["image_id"] = image_id
    result["generated_artifacts"] = generated_artifacts(output, image_id)
    write_result(output, result)
    return True


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path(os.environ.get("PG_TIDE_CLEANROOM_OUTPUT", DEFAULT_OUTPUT)))
    parser.add_argument("--image", help="override the generated Docker image tag")
    args = parser.parse_args()

    source_checkout: dict[str, object] = {"before_image_build": git_snapshot()}
    output = args.output if args.output.is_absolute() else ROOT / args.output
    output.mkdir(parents=True, exist_ok=True)
    output.chmod(0o777)
    image_key = hashlib.sha256(
        b"".join(path.read_bytes() for path in (HARNESS / "Dockerfile", ROOT / "Cargo.lock", ROOT / "rust-toolchain.toml"))
    ).hexdigest()[:16]
    image = args.image or os.environ.get("PG_TIDE_CLEANROOM_IMAGE", f"pg-tide-extension-cleanroom:{image_key}")

    docker = shutil.which("docker")
    if docker is None:
        message = "Docker is required for the authoritative extension clean room"
        print(f"clean room unavailable: {message}", file=sys.stderr)
        write_failure(output, "infrastructure_error", message, image, source_checkout)
        return 2

    build = subprocess.run(
        [
            docker,
            "buildx",
            "build",
            "--load",
            "--pull",
            "--file",
            str(HARNESS / "Dockerfile"),
            "--tag",
            image,
            str(ROOT),
        ],
        check=False,
        cwd=ROOT,
    )
    source_checkout["after_image_build"] = git_snapshot()
    if build.returncode:
        message = f"clean-room image build exited with status {build.returncode}"
        write_failure(output, "infrastructure_error", message, image, source_checkout)
        return build.returncode

    inspect = subprocess.run(
        [docker, "image", "inspect", "--format", "{{.Id}}", image],
        check=False,
        capture_output=True,
        text=True,
    )
    image_id = inspect.stdout.strip() if inspect.returncode == 0 else None
    env = os.environ.copy()
    commit = git_value("rev-parse", "HEAD")
    before = source_checkout["before_image_build"]
    env.update(
        {
            "CLEANROOM_COMMIT": commit or "unknown",
            "CLEANROOM_DIRTY": "true" if isinstance(before, dict) and before.get("dirty") is True else "false",
            "CLEANROOM_IMAGE_ID": image_id or "unknown",
        }
    )
    run = subprocess.run(
        [
            docker,
            "run",
            "--rm",
            "--init",
            "--env",
            f"CLEANROOM_COMMIT={env['CLEANROOM_COMMIT']}",
            "--env",
            f"CLEANROOM_DIRTY={env['CLEANROOM_DIRTY']}",
            "--env",
            f"CLEANROOM_IMAGE_ID={env['CLEANROOM_IMAGE_ID']}",
            "--volume",
            f"{output}:/output",
            image,
        ],
        check=False,
        cwd=ROOT,
        env=env,
    )
    source_checkout["after_container"] = git_snapshot()
    if not (output / "result.json").exists():
        write_failure(output, "infrastructure_error", "clean-room container produced no result.json", image, source_checkout, image_id)
    elif not attach_source_evidence(output, source_checkout, image_id):
        write_failure(output, "infrastructure_error", "clean-room result.json was unreadable", image, source_checkout, image_id)
    return run.returncode


if __name__ == "__main__":
    raise SystemExit(main())
