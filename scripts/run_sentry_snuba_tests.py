#!/usr/bin/env python3
"""Run Sentry's Snuba tests. Run it from a getsentry/sentry checkout.

PRs that change the Snuba API run every test marked `snuba_ci` or `snuba`,
which needs Sentry's whole suite collected. Other PRs run only the `snuba_ci`
tests, so pytest imports only the test files that mention that marker. A
broken test file elsewhere in Sentry then can't fail this job. This relies on
Sentry applying `snuba_ci` in the test file itself, as its tests/AGENTS.md
asks, not through a base class or helper defined in another file.

Env: API_CHANGES ("true" or not), XDIST_WORKERS, PYTEST_ADDOPTS (optional).
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
from pathlib import Path

SNUBA_CI_MARKER = "snuba_ci"
MARKER_PATTERN = re.compile(rf"\b{SNUBA_CI_MARKER}\b")


def snuba_ci_files(root: Path) -> list[str]:
    """Test files under root/tests that mention the marker, relative to root.
    Fails when none do, so a renamed marker can't select nothing."""
    files = sorted(
        path.relative_to(root).as_posix()
        for path in (root / "tests").rglob("*.py")
        if MARKER_PATTERN.search(path.read_text(encoding="utf-8", errors="replace"))
    )
    if not files:
        raise SystemExit(f"No test file under {root / 'tests'} mentions {SNUBA_CI_MARKER}.")
    return files


def pytest_env(environ: dict[str, str], root: Path) -> dict[str, str]:
    api_changes = environ.get("API_CHANGES") == "true"
    markers = f"{SNUBA_CI_MARKER} or snuba" if api_changes else SNUBA_CI_MARKER
    env = dict(environ)
    env["PYTEST_ADDOPTS"] = (
        f"{environ.get('PYTEST_ADDOPTS', '')} -k 'not __In' -m '{markers}' "
        f"-n {environ['XDIST_WORKERS']} --dist=loadfile -vv"
    ).strip()
    if not api_changes:
        selected_tests_file = root / ".artifacts" / "snuba-ci-tests.txt"
        selected_tests_file.parent.mkdir(parents=True, exist_ok=True)
        selected_tests_file.write_text("".join(f"{path}\n" for path in snuba_ci_files(root)))
        # Sentry's pytest plugin skips importing test files not listed here.
        env["SELECTED_TESTS_FILE"] = str(selected_tests_file)
    return env


def main() -> int:
    env = pytest_env(dict(os.environ), Path.cwd())
    return subprocess.call(["make", "test-python-ci"], env=env)


if __name__ == "__main__":
    sys.exit(main())
