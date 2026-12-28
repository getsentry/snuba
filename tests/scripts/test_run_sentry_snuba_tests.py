from pathlib import Path

import pytest

from scripts.run_sentry_snuba_tests import pytest_env, snuba_ci_files

BASE_ENV = {"XDIST_WORKERS": "2", "PYTEST_ADDOPTS": "--reruns 0"}


def write(root: Path, path: str, text: str) -> None:
    file = root / path
    file.parent.mkdir(parents=True, exist_ok=True)
    file.write_text(text)


@pytest.fixture
def sentry_root(tmp_path: Path) -> Path:
    write(tmp_path, "tests/sentry/snuba/test_a.py", "@pytest.mark.snuba_ci\ndef test_a(): ...\n")
    write(tmp_path, "tests/snuba/b/test_b.py", "pytestmark = [pytest.mark.snuba_ci]\n")
    write(tmp_path, "tests/sentry/test_other.py", "@pytest.mark.snuba\ndef test_c(): ...\n")
    write(tmp_path, "tests/sentry/test_prefix.py", "# not_snuba_ci_marker\n")
    write(tmp_path, "tests/sentry/snuba/data.json", "snuba_ci\n")
    write(tmp_path, "src/sentry/thing.py", "snuba_ci\n")
    return tmp_path


def test_snuba_ci_files_finds_files_that_use_the_marker(sentry_root: Path) -> None:
    assert snuba_ci_files(sentry_root) == [
        "tests/sentry/snuba/test_a.py",
        "tests/snuba/b/test_b.py",
    ]


def test_snuba_ci_files_fails_when_no_file_uses_the_marker(tmp_path: Path) -> None:
    write(tmp_path, "tests/sentry/test_other.py", "@pytest.mark.snuba\n")
    with pytest.raises(SystemExit):
        snuba_ci_files(tmp_path)


def test_api_changes_collect_everything(sentry_root: Path) -> None:
    env = pytest_env({**BASE_ENV, "API_CHANGES": "true"}, sentry_root)

    assert env["PYTEST_ADDOPTS"] == (
        "--reruns 0 -k 'not __In' -m 'snuba_ci or snuba' -n 2 --dist=loadfile -vv"
    )
    assert "SELECTED_TESTS_FILE" not in env
    assert not (sentry_root / ".artifacts").exists()


@pytest.mark.parametrize("api_changes", ["false", ""])
def test_other_changes_select_snuba_ci_files(api_changes: str, sentry_root: Path) -> None:
    env = pytest_env({**BASE_ENV, "API_CHANGES": api_changes}, sentry_root)

    assert env["PYTEST_ADDOPTS"] == (
        "--reruns 0 -k 'not __In' -m 'snuba_ci' -n 2 --dist=loadfile -vv"
    )
    selected = Path(env["SELECTED_TESTS_FILE"])
    assert selected == sentry_root / ".artifacts" / "snuba-ci-tests.txt"
    assert selected.read_text().splitlines() == [
        "tests/sentry/snuba/test_a.py",
        "tests/snuba/b/test_b.py",
    ]
