#!/usr/bin/env python3
"""Experiment only: check that planned filtered shards select exactly what one
full collection selects, for each marker expression and shard count."""

from __future__ import annotations

import os
import subprocess
import sys
import time
from collections import Counter

PATHS = [
    "tests",
    "--ignore",
    "tests/acceptance",
    "--ignore",
    "tests/apidocs",
    "--ignore",
    "tests/js",
    "--ignore",
    "tests/tools",
]
CASES = [("snuba_ci", 2), ("snuba_ci or snuba", 8), ("snuba_ci or snuba", 4)]
SHARD_ENV = ("TOTAL_TEST_GROUPS", "TEST_GROUP", "SELECTED_TESTS_FILE", "PYTEST_SHARD_PARTS")


def collect(command: list[str], markers: str, env: dict[str, str]) -> Counter[str]:
    start = time.monotonic()
    proc = subprocess.run(
        [
            *command,
            *PATHS,
            "--collect-only",
            "-q",
            "-p",
            "no:cacheprovider",
            "-k",
            "not __In",
            "-m",
            markers,
        ],
        env=env,
        capture_output=True,
        text=True,
    )
    if proc.returncode not in (0, 5):
        sys.stdout.write(proc.stdout[-5000:] + proc.stderr[-5000:])
        raise SystemExit(f"collection failed with exit code {proc.returncode}")
    nodeids = Counter(line for line in proc.stdout.splitlines() if "::" in line)
    print(f"  {len(nodeids)} tests in {time.monotonic() - start:.0f}s", flush=True)
    return nodeids


def main() -> int:
    base = {k: v for k, v in os.environ.items() if k not in SHARD_ENV}
    base.pop("PYTEST_SELECTED_FILTERED_PLAN", None)
    baselines: dict[str, Counter[str]] = {}
    failed = False
    for markers, shards in CASES:
        if markers not in baselines:
            print(f"full collection, -m '{markers}'", flush=True)
            baselines[markers] = collect([sys.executable, "-b", "-m", "pytest"], markers, base)
        sharded: Counter[str] = Counter()
        for group in range(shards):
            print(f"planned shard {group + 1}/{shards}, -m '{markers}'", flush=True)
            env = base | {
                "TOTAL_TEST_GROUPS": str(shards),
                "TEST_GROUP": str(group),
                "TEST_GROUP_STRATEGY": "ROUND_ROBIN",
                "PYTEST_SELECTED_FILTERED_PLAN": "1",
            }
            sharded += collect(
                [sys.executable, "-b", ".github/workflows/scripts/pytest-selected.py"], markers, env
            )
        baseline = baselines[markers]
        missing = baseline - sharded
        extra = sharded - baseline
        print(
            f"RESULT -m '{markers}' x{shards}: baseline {sum(baseline.values())}, "
            f"sharded {sum(sharded.values())}, missing {sum(missing.values())}, "
            f"extra or repeated {sum(extra.values())}",
            flush=True,
        )
        for nodeid in sorted(missing)[:20]:
            print(f"  missing {nodeid}")
        for nodeid in sorted(extra)[:20]:
            print(f"  extra {nodeid}")
        failed |= bool(missing or extra) or not baseline
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
