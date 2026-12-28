import uuid
from typing import Any

import pytest
from google.protobuf.timestamp_pb2 import Timestamp
from sentry_protos.snuba.v1.endpoint_trace_item_table_pb2 import TraceItemTableRequest
from sentry_protos.snuba.v1.request_common_pb2 import (
    JoinAggregationAndFilter,
    JoinAggregationComparisonFilter,
    JoinAggregationFilter,
    JoinAggregationOrFilter,
    RequestMeta,
    TraceItemFilterWithType,
    TraceItemType,
)
from sentry_protos.snuba.v1.trace_item_attribute_pb2 import (
    AttributeAggregation,
    AttributeKey,
    ExtrapolationMode,
    Function,
)
from sentry_protos.snuba.v1.trace_item_filter_pb2 import ExistsFilter, TraceItemFilter

from snuba.downsampled_storage_tiers import Tier
from snuba.query.expressions import DangerousRawSQL, Expression, FunctionCall
from snuba.utils.metrics.timer import Timer
from snuba.web.rpc.common.cross_item_queries import (
    JoinKey,
    cross_item_condition,
    default_join_key,
    effective_join_key,
    join_aggregation_filter_to_expression,
)
from snuba.web.rpc.common.exceptions import BadSnubaRPCRequestException

SPAN = TraceItemType.TRACE_ITEM_TYPE_SPAN
LOG = TraceItemType.TRACE_ITEM_TYPE_LOG
OCCURRENCE = TraceItemType.TRACE_ITEM_TYPE_OCCURRENCE
SESSION = TraceItemType.TRACE_ITEM_TYPE_USER_SESSION
SESSION_STATE = TraceItemType.TRACE_ITEM_TYPE_USER_SESSION_STATE
S = AttributeKey.Type.TYPE_STRING


def _meta(item_type: Any) -> RequestMeta:
    return RequestMeta(
        organization_id=1,
        project_ids=[1, 2],
        referrer="test.cross_item_join_key",
        request_id=str(uuid.uuid4()),
        start_timestamp=Timestamp(seconds=1_700_000_000),
        end_timestamp=Timestamp(seconds=1_700_086_400),
        trace_item_type=item_type,
    )


def _exists(name: str) -> TraceItemFilter:
    return TraceItemFilter(exists_filter=ExistsFilter(key=AttributeKey(name=name, type=S)))


def _filter(
    item_type: Any,
    name: str = "x",
    join_key: Any = JoinKey.JOIN_KEY_UNSPECIFIED,
    aggregation_filter: JoinAggregationFilter | None = None,
) -> TraceItemFilterWithType:
    f = TraceItemFilterWithType(item_type=item_type, filter=_exists(name), join_key=join_key)
    if aggregation_filter is not None:
        f.aggregation_filter.CopyFrom(aggregation_filter)
    return f


def _more_than(n: float, key: str = "sentry.session_id") -> JoinAggregationFilter:
    return JoinAggregationFilter(
        comparison_filter=JoinAggregationComparisonFilter(
            aggregation=AttributeAggregation(
                aggregate=Function.FUNCTION_UNIQ,
                key=AttributeKey(name=key, type=S),
                extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
            ),
            op=JoinAggregationComparisonFilter.OP_GREATER_THAN,
            val=n,
        )
    )


def _conditions(item_type: Any, filters: list[TraceItemFilterWithType]) -> list[str]:
    meta = _meta(item_type)
    expression = cross_item_condition(
        TraceItemTableRequest(meta=meta, trace_filters=filters),
        meta,
        filters,
        Tier.TIER_1,
        Timer("test"),
    )
    parts: list[Expression] = (
        list(expression.parameters)
        if isinstance(expression, FunctionCall) and expression.function_name == "and"
        else [expression]
    )
    assert all(isinstance(p, DangerousRawSQL) for p in parts)
    return [p.sql for p in parts]  # type: ignore[attr-defined]


@pytest.mark.parametrize(
    "requested, filter_item_type, expected",
    [
        (SPAN, LOG, JoinKey.JOIN_KEY_TRACE),
        (LOG, OCCURRENCE, JoinKey.JOIN_KEY_TRACE),
        (OCCURRENCE, SESSION, JoinKey.JOIN_KEY_TRACE),
        (SESSION, SESSION, JoinKey.JOIN_KEY_SESSION),
        (SESSION_STATE, SESSION, JoinKey.JOIN_KEY_SESSION),
        (SESSION_STATE, SESSION_STATE, JoinKey.JOIN_KEY_SESSION),
        (SESSION, OCCURRENCE, JoinKey.JOIN_KEY_USER),
        (SESSION_STATE, SPAN, JoinKey.JOIN_KEY_USER),
    ],
)
def test_default_join_key(requested: Any, filter_item_type: Any, expected: Any) -> None:
    assert default_join_key(requested, filter_item_type) == expected
    assert effective_join_key(requested, _filter(filter_item_type)) == expected


def test_explicit_join_key_wins_over_the_default() -> None:
    assert (
        effective_join_key(SPAN, _filter(SESSION, join_key=JoinKey.JOIN_KEY_SESSION))
        == JoinKey.JOIN_KEY_SESSION
    )
    assert (
        effective_join_key(SESSION_STATE, _filter(OCCURRENCE, join_key=JoinKey.JOIN_KEY_TRACE))
        == JoinKey.JOIN_KEY_TRACE
    )


def test_no_filters_is_rejected() -> None:
    with pytest.raises(BadSnubaRPCRequestException):
        _conditions(SPAN, [])


def test_unknown_join_key_is_rejected() -> None:
    with pytest.raises(BadSnubaRPCRequestException):
        effective_join_key(SPAN, _filter(LOG, join_key=42))


def test_trace_join_is_unchanged() -> None:
    for key in (JoinKey.JOIN_KEY_UNSPECIFIED, JoinKey.JOIN_KEY_TRACE):
        (sql,) = _conditions(SPAN, [_filter(LOG, "a", key), _filter(OCCURRENCE, "b", key)])
        assert sql.startswith("trace_id IN (SELECT trace_id FROM ")
        assert "GROUP BY organization_id, project_id, trace_id" in sql
        assert "HAVING greater(countIf(" in sql
        assert "equals(item_type, 3)" in sql and "equals(item_type, 7)" in sql


def test_session_join() -> None:
    (sql,) = _conditions(SPAN, [_filter(SESSION, "classifier.name", JoinKey.JOIN_KEY_SESSION)])
    assert sql.startswith("session_id IN (SELECT session_id FROM ")
    assert "session_id != toUUID('00000000-0000-0000-0000-000000000000')" in sql
    assert "GROUP BY session_id" in sql


def test_user_join_reads_each_item_types_user_id() -> None:
    (sql,) = _conditions(SESSION_STATE, [_filter(OCCURRENCE, "x", JoinKey.JOIN_KEY_USER)])
    assert sql.startswith("attributes_string_1['user.id'] IN (SELECT ifNull(multiIf(")
    assert "equals(item_type, 7)" in sql
    assert "'user_id'" in sql
    assert "notEquals(ifNull(" in sql


def test_user_join_on_occurrences_reads_their_user_id() -> None:
    (sql,) = _conditions(OCCURRENCE, [_filter(SESSION, "x", JoinKey.JOIN_KEY_USER)])
    assert sql.startswith("attributes_string_18['user_id'] IN (")


def test_defaults_on_sessions_keep_their_joins() -> None:
    sessions_sql, users_sql = _conditions(SESSION_STATE, [_filter(OCCURRENCE), _filter(SESSION)])
    assert sessions_sql.startswith("session_id IN (")
    assert users_sql.startswith("attributes_string_1['user.id'] IN (")


def test_aggregation_filter_is_the_subquerys_having() -> None:
    (sql,) = _conditions(
        SESSION_STATE,
        [
            _filter(
                SESSION,
                "session.status",
                JoinKey.JOIN_KEY_USER,
                aggregation_filter=_more_than(5),
            )
        ],
    )
    assert sql.startswith("attributes_string_1['user.id'] IN (")
    having = sql[sql.index(" HAVING ") :]
    assert having.startswith(" HAVING greater(round(uniqIfOrNull(")
    assert "5.0)" in having


def test_aggregation_filter_on_the_trace() -> None:
    (sql,) = _conditions(SPAN, [_filter(OCCURRENCE, aggregation_filter=_more_than(10, "x"))])
    assert sql.startswith("trace_id IN (SELECT trace_id FROM ")
    assert " HAVING greater(round(uniqIfOrNull(" in sql


def test_aggregated_filter_gets_its_own_subquery() -> None:
    conditions = _conditions(
        SESSION_STATE,
        [
            _filter(OCCURRENCE, "a"),
            _filter(SPAN, "b", JoinKey.JOIN_KEY_USER),
            _filter(SESSION, "c", JoinKey.JOIN_KEY_USER, aggregation_filter=_more_than(5)),
        ],
    )
    assert len(conditions) == 2
    shared, aggregated = conditions
    assert "HAVING" in shared and "countIf" in shared
    assert "equals(item_type, 12)" not in shared
    assert "equals(item_type, 12)" in aggregated and "HAVING greater(round(" in aggregated


def test_join_aggregation_and_or() -> None:
    meta = _meta(SESSION_STATE)
    both = join_aggregation_filter_to_expression(
        JoinAggregationFilter(
            and_filter=JoinAggregationAndFilter(filters=[_more_than(1), _more_than(2)])
        ),
        meta,
    )
    either = join_aggregation_filter_to_expression(
        JoinAggregationFilter(
            or_filter=JoinAggregationOrFilter(filters=[_more_than(1), _more_than(2)])
        ),
        meta,
    )
    assert isinstance(both, FunctionCall) and both.function_name == "and"
    assert isinstance(either, FunctionCall) and either.function_name == "or"
    one = join_aggregation_filter_to_expression(
        JoinAggregationFilter(and_filter=JoinAggregationAndFilter(filters=[_more_than(1)])), meta
    )
    assert one == join_aggregation_filter_to_expression(_more_than(1), meta)


@pytest.mark.parametrize(
    "agg_filter",
    [
        JoinAggregationFilter(),
        JoinAggregationFilter(and_filter=JoinAggregationAndFilter()),
        JoinAggregationFilter(
            comparison_filter=JoinAggregationComparisonFilter(
                op=JoinAggregationComparisonFilter.OP_GREATER_THAN, val=1
            )
        ),
        JoinAggregationFilter(
            comparison_filter=JoinAggregationComparisonFilter(
                aggregation=AttributeAggregation(
                    aggregate=Function.FUNCTION_COUNT, key=AttributeKey(name="x", type=S)
                ),
                op=JoinAggregationComparisonFilter.OP_UNSPECIFIED,
                val=1,
            )
        ),
    ],
)
def test_malformed_aggregation_filters_are_rejected(agg_filter: JoinAggregationFilter) -> None:
    with pytest.raises(BadSnubaRPCRequestException):
        join_aggregation_filter_to_expression(agg_filter, _meta(SESSION_STATE))
