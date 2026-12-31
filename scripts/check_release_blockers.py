"""Check all open blockers before evaluating candidate evidence."""
import json
import os
import subprocess


def blockers(pages):
    if not isinstance(pages, list) or not pages or not all(isinstance(p, list) for p in pages):
        raise ValueError("Missing or malformed issue pages")
    return sorted(
        issue["number"] for page in pages for issue in page
        if "pull_request" not in issue
        and any(label["name"] in {"priority/P0", "priority/P1", "release-blocking"}
                for label in issue["labels"])
    )


def main():
    repo = os.environ["GITHUB_REPOSITORY"]
    pages = subprocess.check_output(
        ["gh", "api", "--paginate", "--slurp", f"repos/{repo}/issues?state=open&per_page=100"],
        text=True,
    )
    found = blockers(json.loads(pages))
    if found:
        raise SystemExit(f"Open release blockers for {os.environ['GITHUB_REF_NAME']}: {found}")
    print(f"No open release blockers for {os.environ['GITHUB_REF_NAME']} at {os.environ['TAG_SHA']}")


if __name__ == "__main__":
    main()
