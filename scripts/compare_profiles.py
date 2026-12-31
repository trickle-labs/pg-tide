"""Compare all scheduled repetitions, keeping diagnostics for failing profiles."""
import json
from pathlib import Path
import subprocess
import sys
import tomllib


def compare(root, run=subprocess.run):
    config = tomllib.loads(Path("benchmarks/budgets-v1.toml").read_text())
    reports = root / "comparisons"
    reports.mkdir(parents=True, exist_ok=True)
    failed = []
    for profile in config["required_profiles"]:
        report = reports / f"{profile}.json"
        report.unlink(missing_ok=True)
        args = [sys.executable, "scripts/check_operational_budgets.py",
                "--tier", "scheduled", "--profile", profile, "--report", str(report)]
        for i in range(1, config["tiers"]["scheduled"]["min_samples"] + 1):
            args.extend(["--result", str(root / f"{profile}-{i}.json")])
        result = run(args, capture_output=True, text=True)
        if result.returncode or not report.exists():
            failed.append(profile)
            if not report.exists():
                report.write_text(json.dumps({"status": "incomplete", "error": result.stderr}))
    if failed:
        print("Failed profiles", *failed, file=sys.stderr)
    return int(bool(failed))


if __name__ == "__main__":
    sys.exit(compare(Path("target/operational-benchmarks")))
