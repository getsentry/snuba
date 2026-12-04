from __future__ import annotations

import pytest

from snuba.attribution import get_app_id
from snuba.attribution.attribution_info import AttributionInfo
from snuba.clickhouse.columns import ColumnSet
from snuba.clickhouse.query import Query
from snuba.datasets.storages.factory import get_writable_storage
from snuba.datasets.storages.storage_key import StorageKey
from snuba.query.data_source.simple import Table
from snuba.query.dsl import and_cond, column, equals, literal
from snuba.query.query_settings import HTTPQuerySettings
from snuba.web import QueryException
from snuba.web.delete_query import _execute_query, _get_attribution_info


@pytest.mark.eap
@pytest.mark.redis_db
def test_delete_query_clickhouse_error() -> None:
    from_clause = Table(
        "eap_items_1_local",
        ColumnSet([]),
        storage_key=StorageKey.EAP_ITEMS,
    )

    query = Query(
        from_clause=from_clause,
        condition=and_cond(
            equals(column("organization_id"), literal(10)),
            equals(column("bad_column_name"), literal(3)),
        ),
        on_cluster=None,
        is_delete=True,
    )

    storage = get_writable_storage(StorageKey("eap_items"))
    attr_into = AttributionInfo(
        get_app_id("blah"),
        {"project_id": 123, "referrer": "r"},
        "blah",
        None,
        None,
        None,
    )
    with pytest.raises(QueryException) as excinfo:
        _execute_query(
            query=query,
            storage=storage,
            table="eap_items_1_local",
            cluster_name="cluster_name",
            attribution_info=attr_into,
            query_settings=HTTPQuerySettings(),
        )

    assert "bad_column_name" in excinfo.value.message


def test_client_cross_org_query_flag_is_stripped() -> None:
    tenant_ids: dict[str, str | int] = {
        "organization_id": 1,
        "referrer": "my_request",
        "cross_org_query": 1,
    }
    info = _get_attribution_info(
        {
            "tenant_ids": tenant_ids,
            "referrer": "my_request",
            "app_id": "test",
            "team": "test",
            "parent_api": "test",
            "feature": "test",
        }
    )
    assert "cross_org_query" not in info.tenant_ids
    assert info.tenant_ids["organization_id"] == 1
    # Original mapping from the request body must not be mutated.
    assert "cross_org_query" in tenant_ids
