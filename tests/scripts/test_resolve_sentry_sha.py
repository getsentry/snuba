import io
import json
import zipfile
from typing import Any

import pytest

from scripts.resolve_sentry_sha import known_good_sha, sentry_jobs_passed

API = "https://api.github.com/repos/getsentry/snuba/actions"
RUNS_URL = f"{API}/workflows/ci.yml/runs?branch=master&event=push&status=completed&per_page=30"
SHA_A = "a" * 40
SHA_B = "b" * 40


def job(name: str, conclusion: str) -> dict[str, str]:
    return {"name": name, "conclusion": conclusion}


def artifact_zip(sha: str) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("sentry-sha.txt", f"{sha}\n")
    return buffer.getvalue()


class FakeGitHub:
    def __init__(self, runs: list[dict[str, Any]]) -> None:
        self.responses: dict[str, Any] = {
            RUNS_URL: {"workflow_runs": [{"id": run["id"]} for run in runs]}
        }
        for run in runs:
            self.responses[f"{API}/runs/{run['id']}/jobs?per_page=100"] = {"jobs": run["jobs"]}
            artifacts = []
            if "sha" in run:
                url = f"https://download/{run['id']}"
                artifacts.append(
                    {"archive_download_url": url, "expired": run.get("expired", False)}
                )
                self.responses[url] = artifact_zip(run["sha"])
            self.responses[f"{API}/runs/{run['id']}/artifacts?name=sentry-sha"] = {
                "artifacts": artifacts
            }
        self.fetched: list[str] = []

    def fetch(self, url: str) -> bytes:
        self.fetched.append(url)
        response = self.responses[url]
        return response if isinstance(response, bytes) else json.dumps(response).encode()


PASSED = [job("tests", "success"), job("sentry (0)", "success"), job("sentry (1)", "success")]


def test_newest_run_with_passing_sentry_jobs_wins() -> None:
    github = FakeGitHub(
        [
            {"id": 3, "jobs": [job("sentry (0)", "success"), job("sentry (1)", "failure")]},
            {"id": 2, "jobs": PASSED, "sha": SHA_A},
            {"id": 1, "jobs": PASSED, "sha": SHA_B},
        ]
    )
    assert known_good_sha(github.fetch, "getsentry/snuba") == SHA_A
    assert f"{API}/runs/3/artifacts?name=sentry-sha" not in github.fetched
    assert f"{API}/runs/1/jobs?per_page=100" not in github.fetched


def test_runs_without_a_live_artifact_are_skipped() -> None:
    github = FakeGitHub(
        [
            {"id": 3, "jobs": PASSED},
            {"id": 2, "jobs": PASSED, "sha": SHA_A, "expired": True},
            {"id": 1, "jobs": PASSED, "sha": SHA_B},
        ]
    )
    assert known_good_sha(github.fetch, "getsentry/snuba") == SHA_B


def test_no_good_run_returns_none() -> None:
    github = FakeGitHub([{"id": 1, "jobs": [job("sentry (0)", "cancelled")], "sha": SHA_A}])
    assert known_good_sha(github.fetch, "getsentry/snuba") is None


def test_malformed_artifact_fails() -> None:
    github = FakeGitHub([{"id": 1, "jobs": PASSED, "sha": "not-a-sha"}])
    with pytest.raises(SystemExit):
        known_good_sha(github.fetch, "getsentry/snuba")


@pytest.mark.parametrize(
    "jobs, passed",
    [
        (PASSED, True),
        ([job("tests", "success")], False),
        ([job("sentry (0)", "success"), job("sentry (1)", "skipped")], False),
    ],
)
def test_sentry_jobs_passed(jobs: list[dict[str, str]], passed: bool) -> None:
    assert sentry_jobs_passed(jobs) is passed
