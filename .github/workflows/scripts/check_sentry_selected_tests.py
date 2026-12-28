#!/usr/bin/env python3
"""Check the tests that the `sentry` job's shards selected, across all shards.

A shard may select no tests, but every shard in SENTRY_SHARDS must report, the
shards together must select at least one test, and no test may run in two
shards. Each report is the shard's pytest-json-report file, one directory per
shard under --reports-dir.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections import Counter
from pathlib import Path


def check(reports_dir: Path, shards: list[int]) -> list[str]:
    reports = sorted(reports_dir.glob("*/pytest.json"))
    errors = []
    if len(reports) != len(shards):
        errors.append(f"expected {len(shards)} shard reports, found {len(reports)}")

    shards_per_test: Counter[str] = Counter()
    for report in reports:
        nodeids = {test["nodeid"] for test in json.loads(report.read_text())["tests"]}
        print(f"{report.parent.name}: {len(nodeids)} tests")
        shards_per_test.update(nodeids)

    if not shards_per_test:
        errors.append("the shards selected no tests")
    repeated = sorted(nodeid for nodeid, count in shards_per_test.items() if count > 1)
    if repeated:
        errors.append(f"{len(repeated)} tests ran in more than one shard, such as {repeated[0]}")
    return errors


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reports-dir", type=Path, required=True)
    args = parser.parse_args()
    shards = json.loads(os.environ["SENTRY_SHARDS"])
    errors = check(args.reports_dir, shards)
    for error in errors:
        print(f"error: {error}", file=sys.stderr)
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
