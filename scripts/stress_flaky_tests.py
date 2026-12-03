#!/usr/bin/env python3
"""Run the Python test suite several times in a row and report every failure.

Temporary harness for the ClickHouse empty-result flake. A failing run does not
stop the loop. The script exits non-zero when any run had a failure.
"""

import argparse
import subprocess
import sys
import xml.etree.ElementTree as ET
from pathlib import Path


def failures(junit: Path) -> list[tuple[str, str]]:
    found: list[tuple[str, str]] = []
    for case in ET.parse(junit).iter("testcase"):
        for tag in ("failure", "error"):
            problem = case.find(tag)
            if problem is not None:
                node_id = f"{case.get('classname')}::{case.get('name')}"
                message = (problem.get("message") or "").splitlines()
                found.append((node_id, message[0][:200] if message else ""))
    return found


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--repeats", type=int, required=True)
    parser.add_argument("--workers", type=int, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)

    failed_runs = 0
    for run in range(1, args.repeats + 1):
        junit = args.out / f"run-{run}.xml"
        command = [
            sys.executable,
            "-m",
            "pytest",
            "-q",
            "-p",
            "no:cacheprovider",
            "-n",
            str(args.workers),
            "--dist",
            "loadfile",
            "--ignore",
            "tests/migrations",
            "--junit-xml",
            str(junit),
            "tests",
        ]
        print(f"::group::run {run}/{args.repeats}", flush=True)
        code = subprocess.run(command).returncode
        print("::endgroup::", flush=True)
        if not junit.exists():
            print(f"run {run}: pytest exited {code} without a junit report")
            failed_runs += 1
            continue
        found = failures(junit)
        print(f"run {run}: exit {code}, {len(found)} failed")
        for node_id, message in found:
            print(f"  FAILED {node_id} - {message}")
        if code != 0 or found:
            failed_runs += 1

    print(f"{failed_runs} of {args.repeats} runs had failures")
    return 1 if failed_runs else 0


if __name__ == "__main__":
    sys.exit(main())
