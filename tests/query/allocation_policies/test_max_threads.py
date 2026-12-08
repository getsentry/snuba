from typing import Any

import pytest

from snuba.configs.configuration import ResourceIdentifier
from snuba.query.allocation_policies.resolver import DEFAULT_MAX_THREADS, get_max_threads
from tests.query.allocation_policies.attachment import override_allocation_policy

_ORG = {"organization_id": 1}
_MATCH_ORG = {"organization_id": [1]}
_MATCH_OTHER = {"organization_id": [2]}


def test_unset_is_default() -> None:
    assert DEFAULT_MAX_THREADS == 10
    assert get_max_threads(ResourceIdentifier("errors")) == 10


@pytest.mark.parametrize(
    "blocks, expected",
    [
        pytest.param([{"match": {}, "max_threads": 4}], 4, id="block without policies"),
        pytest.param(
            [{"match": {}, "max_threads": 4}, {"match": _MATCH_ORG, "max_threads": 6}],
            6,
            id="last matching block wins",
        ),
        pytest.param(
            [{"match": {}, "max_threads": 4}, {"match": _MATCH_OTHER, "max_threads": 6}],
            4,
            id="non-matching block ignored",
        ),
        pytest.param(
            [{"match": {}, "max_threads": 4}, {"match": _MATCH_ORG, "policies": []}],
            4,
            id="later block without the key keeps earlier value",
        ),
    ],
)
def test_max_threads_from_blocks(blocks: list[Any], expected: int) -> None:
    with override_allocation_policy({"errors": blocks}):
        assert get_max_threads(ResourceIdentifier("errors"), _ORG) == expected


@pytest.mark.parametrize(
    "blocks, expected",
    [
        pytest.param([{"match": {}, "max_threads": "8"}], 10, id="string ignored"),
        pytest.param([{"match": {}, "max_threads": None}], 10, id="null ignored"),
        pytest.param([{"match": {}, "max_threads": True}], 10, id="bool ignored"),
        pytest.param(["not a block", {"match": {}, "max_threads": 4}], 4, id="malformed block"),
    ],
)
def test_values_the_schema_rejects_are_ignored(
    blocks: list[Any], expected: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The option schema rejects these, so feed them past it.
    monkeypatch.setattr(
        "snuba.query.allocation_policies.resolver.get_mapped_option",
        lambda key, name, default: blocks,
    )
    assert get_max_threads(ResourceIdentifier("errors"), _ORG) == expected


def test_other_resource_is_default() -> None:
    with override_allocation_policy({"errors": [{"match": {}, "max_threads": 4}]}):
        assert get_max_threads(ResourceIdentifier("EAP")) == 10
