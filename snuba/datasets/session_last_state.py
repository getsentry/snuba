from sentry_protos.snuba.v1.request_common_pb2 import TraceItemType

from snuba.query.conditions import get_first_level_and_conditions
from snuba.query.data_source.simple import Entity
from snuba.query.dsl import column
from snuba.query.expressions import Expression, FunctionCall, Literal
from snuba.query.logical import Query

TRACE_ITEM_TYPE_USER_SESSION_STATE = TraceItemType.TRACE_ITEM_TYPE_USER_SESSION_STATE


def _item_type_literal(expression: Expression) -> int | None:
    if not isinstance(expression, FunctionCall) or expression.function_name != "equals":
        return None
    lhs, rhs = expression.parameters
    if lhs == column("item_type") and isinstance(rhs, Literal) and isinstance(rhs.value, int):
        return rhs.value
    if rhs == column("item_type") and isinstance(lhs, Literal) and isinstance(lhs.value, int):
        return lhs.value
    return None


def query_reads_session_last_state(query: Query) -> bool:
    """Whether the query has a top-level `item_type = 16` condition."""
    if not isinstance(query.get_from_clause(), Entity):
        return False
    condition = query.get_condition()
    if condition is None:
        return False
    return any(
        _item_type_literal(c) == TRACE_ITEM_TYPE_USER_SESSION_STATE
        for c in get_first_level_and_conditions(condition)
    )
