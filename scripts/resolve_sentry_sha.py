#!/usr/bin/env python3
"""Pick the getsentry/sentry revision that the `sentry` job tests against.

Pushes to master test the tip of Sentry's master and record it in the
`sentry-sha` artifact. PRs test the revision of the newest master run whose
`sentry` jobs all passed, so a Sentry change that breaks those tests blocks
the pin from advancing instead of failing every Snuba PR. When no such run is
found, PRs fall back to the tip of Sentry's master.

Env: GITHUB_EVENT_NAME, GITHUB_REPOSITORY, GITHUB_TOKEN, GITHUB_OUTPUT,
SHA_FILE (where pushes write the revision for the artifact).
"""

from __future__ import annotations

import io
import json
import os
import re
import subprocess
import sys
import urllib.request
import zipfile
from collections.abc import Callable
from typing import Any

ARTIFACT = "sentry-sha"
ARTIFACT_FILE = "sentry-sha.txt"
SENTRY_JOB_PREFIX = "sentry ("
RUNS_TO_SEARCH = 30
SHA_PATTERN = re.compile(r"[0-9a-f]{40}")

Fetch = Callable[[str], bytes]


def sentry_master_tip() -> str:
    out = subprocess.run(
        ["git", "ls-remote", "https://github.com/getsentry/sentry", "refs/heads/master"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return validated(out.split()[0] if out else "")


def validated(sha: str) -> str:
    if not SHA_PATTERN.fullmatch(sha):
        raise SystemExit(f"Not a commit SHA: {sha!r}")
    return sha


def sentry_jobs_passed(jobs: list[dict[str, Any]]) -> bool:
    sentry = [job for job in jobs if job["name"].startswith(SENTRY_JOB_PREFIX)]
    return bool(sentry) and all(job["conclusion"] == "success" for job in sentry)


def known_good_sha(fetch: Fetch, repo: str) -> str | None:
    api = f"https://api.github.com/repos/{repo}/actions"
    runs = json.loads(
        fetch(
            f"{api}/workflows/ci.yml/runs?branch=master&event=push"
            f"&status=completed&per_page={RUNS_TO_SEARCH}"
        )
    )["workflow_runs"]
    for run in runs:
        jobs = json.loads(fetch(f"{api}/runs/{run['id']}/jobs?per_page=100"))["jobs"]
        if not sentry_jobs_passed(jobs):
            continue
        artifacts = json.loads(fetch(f"{api}/runs/{run['id']}/artifacts?name={ARTIFACT}"))[
            "artifacts"
        ]
        live = [a for a in artifacts if not a["expired"]]
        if not live:
            continue
        with zipfile.ZipFile(io.BytesIO(fetch(live[0]["archive_download_url"]))) as archive:
            return validated(archive.read(ARTIFACT_FILE).decode().strip())
    return None


def github_fetch(token: str) -> Fetch:
    def fetch(url: str) -> bytes:
        request = urllib.request.Request(url, headers={"Accept": "application/vnd.github+json"})
        # Not sent on to the storage host that artifact downloads redirect to.
        request.add_unredirected_header("Authorization", f"Bearer {token}")
        with urllib.request.urlopen(request, timeout=30) as response:
            body: bytes = response.read()
            return body

    return fetch


def main() -> int:
    if os.environ["GITHUB_EVENT_NAME"] == "push":
        sha = sentry_master_tip()
        with open(os.environ["SHA_FILE"], "w") as f:
            f.write(f"{sha}\n")
    else:
        fetch = github_fetch(os.environ["GITHUB_TOKEN"])
        pinned = known_good_sha(fetch, os.environ["GITHUB_REPOSITORY"])
        if pinned is None:
            print("::warning::No master run with passing sentry jobs; using Sentry's master tip.")
        sha = pinned or sentry_master_tip()
    print(f"getsentry/sentry revision: {sha}")
    with open(os.environ["GITHUB_OUTPUT"], "a") as f:
        f.write(f"sha={sha}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
