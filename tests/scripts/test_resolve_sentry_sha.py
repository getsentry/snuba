import io
import json
import urllib.error
import zipfile
from email.message import Message
from pathlib import Path
from typing import Any

import pytest

from scripts import resolve_sentry_sha
from scripts.resolve_sentry_sha import known_good_sha, sentry_jobs_passed

API = "https://api.github.com/repos/getsentry/snuba/actions"
ARTIFACTS_URL = f"{API}/artifacts?name=sentry-sha&per_page=20"
REPO_ID = 1
SHA_A = "a" * 40
SHA_B = "b" * 40


def job(name: str, conclusion: str) -> dict[str, str]:
    return {"name": name, "conclusion": conclusion}


PASSED = [job("tests", "success"), job("sentry (0)", "success"), job("sentry (1)", "success")]


def artifact_zip(sha: str) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("sentry-sha.txt", f"{sha}\n")
    return buffer.getvalue()


class FakeGitHub:
    """Serves the GitHub API responses for a list of runs, newest first."""

    def __init__(self, runs: list[dict[str, Any]]) -> None:
        artifacts = []
        self.responses: dict[str, Any] = {}
        for run in runs:
            url = f"https://download/{run['id']}"
            artifacts.append(
                {
                    "archive_download_url": url,
                    "expired": run.get("expired", False),
                    "workflow_run": {
                        "id": run["id"],
                        "head_branch": run.get("branch", "master"),
                        "head_repository_id": run.get("head_repo", REPO_ID),
                        "repository_id": REPO_ID,
                    },
                }
            )
            self.responses[url] = artifact_zip(run["sha"])
            self.responses[f"{API}/runs/{run['id']}/jobs?per_page=100"] = {"jobs": run["jobs"]}
        self.responses[ARTIFACTS_URL] = {"artifacts": artifacts}
        self.fetched: list[str] = []

    def fetch(self, url: str) -> bytes:
        self.fetched.append(url)
        response = self.responses[url]
        return response if isinstance(response, bytes) else json.dumps(response).encode()


def test_newest_master_run_with_passing_sentry_jobs_wins() -> None:
    github = FakeGitHub(
        [
            {"id": 5, "jobs": PASSED, "sha": SHA_B, "branch": "some-pr"},
            {"id": 4, "jobs": PASSED, "sha": SHA_B, "head_repo": 2},
            {"id": 3, "jobs": PASSED, "sha": SHA_B, "expired": True},
            {
                "id": 2,
                "jobs": [job("sentry (0)", "success"), job("sentry (1)", "failure")],
                "sha": SHA_B,
            },
            {"id": 1, "jobs": PASSED, "sha": SHA_A},
            {"id": 0, "jobs": PASSED, "sha": SHA_B},
        ]
    )
    assert known_good_sha(github.fetch, "getsentry/snuba") == SHA_A
    assert github.fetched == [
        ARTIFACTS_URL,
        f"{API}/runs/2/jobs?per_page=100",
        f"{API}/runs/1/jobs?per_page=100",
        "https://download/1",
    ]


def test_no_artifacts_returns_none_after_one_call() -> None:
    github = FakeGitHub([])
    assert known_good_sha(github.fetch, "getsentry/snuba") is None
    assert github.fetched == [ARTIFACTS_URL]


def test_no_passing_run_returns_none() -> None:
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


def test_pr_falls_back_to_master_tip_when_lookup_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fetch(url: str) -> bytes:
        raise urllib.error.HTTPError(url, 502, "Bad Gateway", Message(), None)

    output = tmp_path / "output"
    monkeypatch.setattr(resolve_sentry_sha, "github_fetch", lambda token: fetch)
    monkeypatch.setattr(resolve_sentry_sha, "sentry_master_tip", lambda: SHA_B)
    monkeypatch.setenv("GITHUB_EVENT_NAME", "pull_request")
    monkeypatch.setenv("GITHUB_REPOSITORY", "getsentry/snuba")
    monkeypatch.setenv("GITHUB_TOKEN", "token")
    monkeypatch.setenv("GITHUB_OUTPUT", str(output))

    assert resolve_sentry_sha.main() == 0
    assert output.read_text() == f"sha={SHA_B}\n"
