from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from check_sentry_selected_tests import check


class CheckTest(unittest.TestCase):
    def setUp(self) -> None:
        self.dir = Path(self.enterContext(tempfile.TemporaryDirectory()))

    def report(self, shard: int, *nodeids: str) -> None:
        path = self.dir / f"sentry-tests-{shard}" / "pytest.json"
        path.parent.mkdir()
        path.write_text(json.dumps({"tests": [{"nodeid": n} for n in nodeids]}))

    def test_empty_shard_passes_when_another_selected_tests(self) -> None:
        self.report(0, "tests/test_a.py::test_one")
        self.report(1)
        self.assertEqual(check(self.dir, [0, 1]), [])

    def test_missing_shard_report_fails(self) -> None:
        self.report(0, "tests/test_a.py::test_one")
        self.assertEqual(check(self.dir, [0, 1]), ["expected 2 shard reports, found 1"])

    def test_no_selected_tests_fails(self) -> None:
        self.report(0)
        self.report(1)
        self.assertEqual(check(self.dir, [0, 1]), ["the shards selected no tests"])

    def test_test_in_two_shards_fails(self) -> None:
        self.report(0, "tests/test_a.py::test_one")
        self.report(1, "tests/test_a.py::test_one", "tests/test_b.py::test_two")
        self.assertEqual(
            check(self.dir, [0, 1]),
            ["1 tests ran in more than one shard, such as tests/test_a.py::test_one"],
        )


if __name__ == "__main__":
    unittest.main()
