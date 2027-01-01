"""Create an unqualified drill inventory or validate a candidate-specific record."""
import argparse
import datetime as dt
import json
from pathlib import Path
import re
import tomllib
from urllib.parse import urlparse


def manifest():
    rows = tomllib.loads(Path("docs/runbook-evidence.toml").read_text())["runbook"]
    paths = {row["id"]: row["path"] for row in rows}
    if len(rows) != 20 or len(paths) != 20:
        raise ValueError("expected 20 distinct scenarios")
    return paths


def template(commit, digest):
    return dict(commit=commit, artifact_sha256=digest, operations=None, release_manager=None,
                drills=[dict(id=name, instructions=path, commit=commit, artifact_sha256=digest,
                             author=None, reviewer=None, date=None, outcome="pending",
                             observation=None, evidence=None, evidence_sha256=None,
                             undocumented_steps=None, correction=None, rerun=None)
                        for name, path in manifest().items()])


def validate(record, commit, digest):
    def require(ok, label):
        if not ok:
            raise ValueError(label)

    def link(value):
        url = urlparse(value or "")
        return url.scheme == "https" and url.hostname and not url.username and not url.query

    def person(value):
        return isinstance(value, str) and re.fullmatch(r"@?[a-zA-Z0-9-]+", value) and (
            value.lstrip("@").lower() not in {"pending", "unknown", "none", "tbd"})

    def identity(value):
        return value.lstrip("@").lower()

    def checksum(value, size=64):
        return re.fullmatch(f"[0-9a-f]{{{size}}}", value or "") and int(value, 16) != 0

    require(checksum(commit, 40) and checksum(digest), "invalid candidate identity")
    require(record["commit"] == commit and record["artifact_sha256"] == digest, "wrong candidate")
    paths = manifest()
    rows = record["drills"]
    require(len(rows) == 20 and {row["id"] for row in rows} == set(paths), "scenario inventory")
    for row in rows:
        name = row["id"]
        require(row["commit"] == commit and row["artifact_sha256"] == digest, name + " stale")
        require(row["instructions"] == paths[name] and row["outcome"] == "passed", name)
        require(person(row["author"]) and person(row["reviewer"]) and
                identity(row["author"]) != identity(row["reviewer"]), name + " independence")
        require(dt.date.fromisoformat(row["date"]) <= dt.date.today(), name + " future date")
        require(link(row["evidence"]) and checksum(row["evidence_sha256"]), name + " evidence")
        require(isinstance(row["observation"], str) and row["observation"].strip(), name + " observation")
        require(isinstance(row["undocumented_steps"], list), name + " deviations")
        if row["undocumented_steps"] or row.get("correction"):
            require(link(row["correction"]) and link(row["rerun"]) and
                    row["rerun"] != row["evidence"], name + " independent rerun")
    for role in ("operations", "release_manager"):
        signoff = record[role]
        require(signoff and signoff["decision"] == "approved" and person(signoff["by"])
                and link(signoff["evidence"]) and signoff["commit"] == commit
                and signoff["artifact_sha256"] == digest, role)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("commit")
    parser.add_argument("sha256")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--template", action="store_true")
    group.add_argument("--record", type=Path)
    args = parser.parse_args()
    if args.template:
        print(json.dumps(template(args.commit, args.sha256), indent=2))
    else:
        try:
            validate(json.loads(args.record.read_text()), args.commit, args.sha256)
        except (KeyError, TypeError, ValueError, OSError) as error:
            parser.error(str(error))
