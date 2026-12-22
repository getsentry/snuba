from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Final

from sentry_conventions.attributes import ATTRIBUTE_METADATA
from sentry_protos.snuba.v1.request_common_pb2 import TraceItemType
from sentry_protos.snuba.v1.trace_item_attribute_pb2 import AttributeKey

from snuba.query.dsl import Functions as f
from snuba.query.dsl import arrayElement, column, literal, map_key_exists
from snuba.query.expressions import (
    Argument,
    Expression,
    FunctionCall,
    Lambda,
    SubscriptableReference,
)


class MalformedAttributeException(Exception):
    """Exception raised when an AttributeKey proto is malformed or invalid.

    This exception is HTTP-agnostic and should be caught and wrapped by
    HTTP-aware code paths that need to return appropriate status codes.
    """

    pass


@dataclass(init=False)
class NormalizedColumn:
    column_name: str
    value_types: Sequence[AttributeKey.Type.ValueType]
    is_attribute_backed: bool
    # The item types whose producers populate the column. For any other item type the column is
    # empty, so the attribute is read from the attribute maps.
    populated_by: frozenset[TraceItemType.ValueType]

    def __init__(
        self,
        *,
        column_name: str,
        value_types: Sequence[AttributeKey.Type.ValueType],
        is_attribute_backed: bool = True,
        populated_by: frozenset[TraceItemType.ValueType] = frozenset(),
    ) -> None:
        """Leave ``populated_by`` out when every item type populates the column."""
        self.column_name = column_name
        self.value_types = value_types
        self.is_attribute_backed = is_attribute_backed
        # UNSPECIFIED is a caller that doesn't know its item type. It always gets the column.
        self.populated_by = frozenset(populated_by or TraceItemType.values()) | {
            TraceItemType.TRACE_ITEM_TYPE_UNSPECIFIED
        }


def sentry_column(column_name: str) -> str:
    return f"sentry.{column_name}"


NORMALIZED_COLUMNS_EAP_ITEMS: Final[Mapping[str, NormalizedColumn]] = {
    sentry_column("organization_id"): NormalizedColumn(
        column_name="organization_id", value_types=[AttributeKey.Type.TYPE_INT]
    ),
    sentry_column("project_id"): NormalizedColumn(
        column_name="project_id", value_types=[AttributeKey.Type.TYPE_INT]
    ),
    sentry_column("timestamp"): NormalizedColumn(
        column_name="timestamp",
        value_types=[
            AttributeKey.Type.TYPE_FLOAT,
            AttributeKey.Type.TYPE_DOUBLE,
            AttributeKey.Type.TYPE_INT,
            AttributeKey.Type.TYPE_STRING,
        ],
    ),
    # trace_id gets converted from a uuid to a string in a storage processor
    sentry_column("trace_id"): NormalizedColumn(
        column_name="trace_id",
        value_types=[AttributeKey.Type.TYPE_STRING],
        is_attribute_backed=False,
    ),
    sentry_column("item_id"): NormalizedColumn(
        column_name="item_id", value_types=[AttributeKey.Type.TYPE_STRING]
    ),
    sentry_column("sampling_weight"): NormalizedColumn(
        column_name="sampling_weight", value_types=[AttributeKey.Type.TYPE_DOUBLE]
    ),
    sentry_column("sampling_factor"): NormalizedColumn(
        column_name="sampling_factor", value_types=[AttributeKey.Type.TYPE_DOUBLE]
    ),
    sentry_column("session_id"): NormalizedColumn(
        column_name="session_id", value_types=[AttributeKey.Type.TYPE_STRING]
    ),
    "gen_ai.conversation.id": NormalizedColumn(
        column_name="ai_conversation_id",
        value_types=[AttributeKey.Type.TYPE_STRING],
        populated_by=frozenset(
            {
                TraceItemType.TRACE_ITEM_TYPE_SPAN,
                TraceItemType.TRACE_ITEM_TYPE_ENRICHMENT_ATTRIBUTES,
            }
        ),
    ),
}


def get_normalized_column(
    attribute_name: str, item_type: TraceItemType.ValueType
) -> NormalizedColumn | None:
    """The column to read ``attribute_name`` from for ``item_type``, or None when it must be
    read from the attribute maps. A caller that doesn't know its item type passes
    ``TRACE_ITEM_TYPE_UNSPECIFIED`` and gets the column."""
    normalized_column = NORMALIZED_COLUMNS_EAP_ITEMS.get(attribute_name)
    if normalized_column is not None and item_type in normalized_column.populated_by:
        return normalized_column
    return None


PROTO_TYPE_TO_CLICKHOUSE_TYPE: Final[Mapping[AttributeKey.Type.ValueType, str]] = {
    AttributeKey.Type.TYPE_INT: "Int64",
    AttributeKey.Type.TYPE_STRING: "String",
    AttributeKey.Type.TYPE_DOUBLE: "Float64",
    AttributeKey.Type.TYPE_FLOAT: "Float64",
    AttributeKey.Type.TYPE_BOOLEAN: "Boolean",
}

PROTO_TYPE_TO_ATTRIBUTE_COLUMN: Final[Mapping[AttributeKey.Type.ValueType, str]] = {
    AttributeKey.Type.TYPE_INT: "attributes_float",
    AttributeKey.Type.TYPE_STRING: "attributes_string",
    AttributeKey.Type.TYPE_DOUBLE: "attributes_float",
    AttributeKey.Type.TYPE_FLOAT: "attributes_float",
    AttributeKey.Type.TYPE_BOOLEAN: "attributes_bool",
}

# Nanosecond timestamps lose their last digits in Float64, so TYPE_INT reads of these keys
# prefer the unbucketed attributes_int map and fall back to the float bucket (same
# precedence as the details endpoint).
PRECISE_INT_ATTRIBUTES: Final[frozenset[str]] = frozenset(
    {
        sentry_column("timestamp_precise"),
        sentry_column("start_timestamp_precise"),
        sentry_column("end_timestamp_precise"),
    }
)


def is_precise_int_read(attr_key: AttributeKey) -> bool:
    return attr_key.type == AttributeKey.Type.TYPE_INT and attr_key.name in PRECISE_INT_ATTRIBUTES


def precise_int_read(
    attribute_name: str, float_value: Expression, alias: str | None = None
) -> Expression:
    """``multiIf(has(mapKeys(attributes_int), name), attributes_int[name], float_value)``.
    attributes_int is an unbucketed Map, so arrayElement, not SubscriptableReference."""
    int_value = f.cast(
        arrayElement(None, column("attributes_int"), literal(attribute_name)),
        f"Nullable({PROTO_TYPE_TO_CLICKHOUSE_TYPE[AttributeKey.Type.TYPE_INT]})",
    )
    int_exists = map_key_exists(column("attributes_int"), literal(attribute_name))
    if alias:
        return f.multiIf(int_exists, int_value, float_value, alias=alias)
    return f.multiIf(int_exists, int_value, float_value)


# Element-typed array attribute types map 1:1 to a single typed array map column, so a
# query on one of these reads exactly that column natively (no cross-column OR/merge).
PROTO_ARRAY_TYPE_TO_COLUMN: Final[Mapping[AttributeKey.Type.ValueType, str]] = {
    AttributeKey.Type.TYPE_ARRAY_STRING: "attributes_array_string",
    AttributeKey.Type.TYPE_ARRAY_INT: "attributes_array_int",
    AttributeKey.Type.TYPE_ARRAY_DOUBLE: "attributes_array_float",
    AttributeKey.Type.TYPE_ARRAY_BOOL: "attributes_array_bool",
}

# Every array-typed AttributeKey type, including the deprecated untyped TYPE_ARRAY (which
# has no element type, so its callers must read all four typed columns).
ARRAY_TYPES: Final[frozenset[AttributeKey.Type.ValueType]] = frozenset(
    {AttributeKey.Type.TYPE_ARRAY, *PROTO_ARRAY_TYPE_TO_COLUMN}
)


def array_element_column(attr_key: AttributeKey) -> str | None:
    """The single typed array column for an element-typed array key
    (TYPE_ARRAY_STRING/INT/DOUBLE/BOOL), or None for the deprecated untyped TYPE_ARRAY.
    """
    return PROTO_ARRAY_TYPE_TO_COLUMN.get(attr_key.type)


def _resolve_canonical(name: str) -> str:
    visited: set[str] = set()
    current = name
    while current in ATTRIBUTE_METADATA:
        meta = ATTRIBUTE_METADATA[current]
        if not meta.deprecation or not meta.deprecation.replacement:
            return current
        if current in visited:
            return current
        visited.add(current)
        current = meta.deprecation.replacement
    return current


def _build_deprecated_attributes() -> dict[str, list[str]]:
    groups: dict[str, set[str]] = defaultdict(set)
    for name, metadata in ATTRIBUTE_METADATA.items():
        if metadata.deprecation and metadata.deprecation.replacement:
            canonical = _resolve_canonical(name)
            groups[canonical].add(name)

    result: dict[str, list[str]] = {}
    for canonical, deprecated_names in groups.items():
        full_group = {canonical} | deprecated_names
        for member in full_group:
            others = full_group - {member}
            if member == canonical:
                result[member] = sorted(others)
            else:
                result[member] = [canonical] + sorted(others - {canonical})
    return result


ATTRIBUTES_TO_COALESCE: dict[str, list[str]] = _build_deprecated_attributes()


def _build_label_mapping_key(attribute_key: AttributeKey) -> str:
    return f"{attribute_key.name}_{AttributeKey.Type.Name(attribute_key.type)}"


def _generate_subscriptable_reference(
    attribute_name: str,
    attribute_type: AttributeKey.Type.ValueType,
    alias: str | None = None,
) -> SubscriptableReference | FunctionCall:
    kwargs = {}
    if alias:
        kwargs["alias"] = alias
    clickhouse_type = PROTO_TYPE_TO_CLICKHOUSE_TYPE[attribute_type]
    if attribute_type == AttributeKey.Type.TYPE_BOOLEAN:
        # Boolean attributes use a Map column without hash buckets,
        # so we use arrayElement directly instead of SubscriptableReference
        # which would be transformed to the nested .key/.value pattern.
        return f.cast(
            arrayElement(
                None,
                column(PROTO_TYPE_TO_ATTRIBUTE_COLUMN[attribute_type]),
                literal(attribute_name),
            ),
            f"Nullable({clickhouse_type})",
            **kwargs,
        )
    if attribute_type == AttributeKey.Type.TYPE_INT:
        return f.cast(
            SubscriptableReference(
                column=column(PROTO_TYPE_TO_ATTRIBUTE_COLUMN[attribute_type]),
                key=literal(attribute_name),
                alias=None,
            ),
            f"Nullable({clickhouse_type})",
            **kwargs,
        )
    return SubscriptableReference(
        column=column(PROTO_TYPE_TO_ATTRIBUTE_COLUMN[attribute_type]),
        key=literal(attribute_name),
        alias=alias,
    )


def coalesced_attribute_names(attribute_name: str) -> list[str]:
    """The attribute name, then its deprecated/replacement aliases."""
    return [attribute_name] + list(ATTRIBUTES_TO_COALESCE.get(attribute_name, ()))


def key_existence_conditions(col_name: str, names: Sequence[str]) -> list[FunctionCall]:
    """One ``has(mapKeys(<col>), <name>)`` existence check per candidate key."""
    return [map_key_exists(column(col_name), literal(name)) for name in names]


def first_present_value(
    values: Sequence[Expression],
    existences: Sequence[FunctionCall],
    *,
    alias: str | None = None,
) -> Expression:
    """``multiIf(exists1, value1, ..., exists_{n-1}, value_{n-1}, value_n)``.
    ``existences`` and ``values`` must be in the same precedence order;
    ``alias`` is applied if supplied."""
    if len(values) == 1:
        return values[0]
    args: list[Expression] = []
    for cond, val in zip(existences[:-1], values[:-1], strict=True):
        args.extend((cond, val))
    args.append(values[-1])
    return f.multiIf(*args, alias=alias) if alias else f.multiIf(*args)


# The typed array map columns (Map(String, Array(T))), in element-type order. Shared by
# the per-attribute SELECT (type_array_typed_columns_select_expressions) and the
# whole-map reads / merges in snuba.web.rpc.common.common.
TYPED_ARRAY_MAP_COLUMNS: tuple[str, ...] = (
    "attributes_array_string",
    "attributes_array_int",
    "attributes_array_float",
    "attributes_array_bool",
)

# Normalized String columns whose unset value ingests as an empty string (not NULL) — e.g.
# ai_conversation_id when a TraceItem has no conversation_id. Because the column is never NULL,
# existence must be checked with notEmpty(...) instead of isNotNull(...), which would otherwise
# match every row (see get_field_existence_expression).
EMPTY_STRING_DEFAULT_COLUMNS: tuple[str, ...] = ("ai_conversation_id",)


def type_array_typed_columns_select_expressions(
    attr_key: AttributeKey,
) -> list[FunctionCall]:
    """Native ``arrayElement`` read per typed array map column, for a deprecated untyped
    ``TYPE_ARRAY`` SELECT whose element type is unknown. Arrays are homogeneous, so one
    sub-column is non-empty; the caller merges them back into one array
    (``merge_typed_array_subcolumns``). Aliased ``"<label_mapping_key>.<column>"`` so
    SELECT and GROUP BY / ORDER BY agree. Element-typed array keys read a single column
    directly (``type_array_typed_element_column_native_array``)."""
    if attr_key.type not in ARRAY_TYPES:
        raise MalformedAttributeException(
            f"type_array_typed_columns_select_expressions expected an array type, got "
            f"{AttributeKey.Type.Name(attr_key.type)}"
        )
    label_mapping_key = _build_label_mapping_key(attr_key)
    return [
        arrayElement(f"{label_mapping_key}.{col}", column(col), literal(attr_key.name))
        for col in TYPED_ARRAY_MAP_COLUMNS
    ]


def type_array_to_membership_array_expression_from_typed_columns(
    attr_key: AttributeKey,
) -> FunctionCall:
    """WHERE-clause membership array for a deprecated untyped ``TYPE_ARRAY`` key, whose
    element type is unknown, so all four typed ``Map(String, Array(T))`` columns must be
    read and concatenated.

    Returns a normalized ``Array(String)`` of every element across all four typed
    columns so value-less per-element comparisons match across types (string elements
    stay as-is, numbers become ``toString(...)``, and bools become
    ``'true'``/``'false'``). Array integers are written only to ``attributes_array_int``
    (not also to the float column — see ``AttributeMap::insert_array`` in the
    ``eap_items`` Rust processor), so the int column must be read for int arrays to
    match; element types never overlap across columns, so no element is duplicated.
    Element-typed array keys instead read their single column natively
    (``type_array_typed_element_column_native_array``).
    """
    if attr_key.type not in ARRAY_TYPES:
        raise MalformedAttributeException(
            f"type_array_to_membership_array_expression_from_typed_columns expected "
            f"an array type, got {AttributeKey.Type.Name(attr_key.type)}"
        )
    alias = f"{_build_label_mapping_key(attr_key)}__array_members"
    name = attr_key.name

    def _to_string_elements(col_name: str) -> FunctionCall:
        x = Argument(None, "x")
        return FunctionCall(
            None,
            "arrayMap",
            (
                Lambda(None, ("x",), FunctionCall(None, "toString", (x,))),
                arrayElement(None, column(col_name), literal(name)),
            ),
        )

    string_elements = arrayElement(None, column("attributes_array_string"), literal(name))
    int_elements = _to_string_elements("attributes_array_int")
    float_elements = _to_string_elements("attributes_array_float")
    bool_x = Argument(None, "x")
    bool_elements = FunctionCall(
        None,
        "arrayMap",
        (
            Lambda(
                None,
                ("x",),
                FunctionCall(None, "if", (bool_x, literal("true"), literal("false"))),
            ),
            arrayElement(None, column("attributes_array_bool"), literal(name)),
        ),
    )
    return FunctionCall(
        alias=alias,
        function_name="arrayConcat",
        parameters=(string_elements, int_elements, float_elements, bool_elements),
    )


def type_array_typed_column_native_array(attr_key: AttributeKey, col: str) -> FunctionCall:
    """Native ``Array(T)`` of one typed array map column's elements, for an array
    membership comparison. The caller compares against the filter value coerced to this
    column's native type, with no string conversion — unlike
    ``type_array_to_membership_array_expression_from_typed_columns``, which normalizes
    every column to ``Array(String)`` for the value-less exists/notEmpty check."""
    if attr_key.type not in ARRAY_TYPES:
        raise MalformedAttributeException(
            f"type_array_typed_column_native_array expected an array type, got "
            f"{AttributeKey.Type.Name(attr_key.type)}"
        )
    alias = f"{_build_label_mapping_key(attr_key)}__array_members_{col}"
    return arrayElement(alias, column(col), literal(attr_key.name))


def type_array_typed_element_column_native_array(
    attr_key: AttributeKey,
) -> FunctionCall:
    """Native ``Array(T)`` read of an element-typed array key's single column
    (TYPE_ARRAY_STRING/INT/DOUBLE/BOOL), aliased with the label-mapping key. This is the
    whole read path for such a key: one column, natively typed, no cross-column concat.
    """
    col = PROTO_ARRAY_TYPE_TO_COLUMN.get(attr_key.type)
    if col is None:
        raise MalformedAttributeException(
            f"type_array_typed_element_column_native_array expected an element-typed array "
            f"type, got {AttributeKey.Type.Name(attr_key.type)}"
        )
    alias = _build_label_mapping_key(attr_key)
    return arrayElement(alias, column(col), literal(attr_key.name))


def attribute_key_to_expression(
    attr_key: AttributeKey,
    item_type: TraceItemType.ValueType,
) -> Expression:
    """Convert an AttributeKey proto to a Snuba Expression.

    Raises:
        MalformedAttributeException: If the attribute key is invalid or malformed.
    """
    if attr_key.type == AttributeKey.Type.TYPE_UNSPECIFIED:
        raise MalformedAttributeException(
            f"attribute key {attr_key.name} must have a type specified"
        )

    alias = _build_label_mapping_key(attr_key)

    if attr_key.name == "attr_key":
        return column("attr_key")

    normalized_column = get_normalized_column(attr_key.name, item_type)
    if normalized_column is not None:
        if attr_key.type not in normalized_column.value_types:
            formatted_attribute_types = ", ".join(
                map(
                    AttributeKey.Type.Name,
                    normalized_column.value_types,
                )
            )
            raise MalformedAttributeException(
                f"Attribute {attr_key.name} must be one of [{formatted_attribute_types}], got {AttributeKey.Type.Name(attr_key.type)}"
            )

        return f.cast(
            column(normalized_column.column_name),
            PROTO_TYPE_TO_CLICKHOUSE_TYPE[attr_key.type],
            alias=alias,
        )

    if is_precise_int_read(attr_key):
        return precise_int_read(
            attr_key.name,
            _generate_subscriptable_reference(attr_key.name, attr_key.type),
            alias=alias,
        )

    if attr_key.type in PROTO_TYPE_TO_ATTRIBUTE_COLUMN:
        if attr_key.name in ATTRIBUTES_TO_COALESCE:
            col_name = PROTO_TYPE_TO_ATTRIBUTE_COLUMN[attr_key.type]
            names = coalesced_attribute_names(attr_key.name)
            values = [_generate_subscriptable_reference(name, attr_key.type) for name in names]
            existences = key_existence_conditions(col_name, names)
            return first_present_value(values, existences, alias=alias)
        return _generate_subscriptable_reference(
            attr_key.name,
            attr_key.type,
            alias,
        )

    if attr_key.type in PROTO_ARRAY_TYPE_TO_COLUMN:
        # Element-typed array key: read its single typed column natively.
        return type_array_typed_element_column_native_array(attr_key)

    if attr_key.type == AttributeKey.Type.TYPE_ARRAY:
        # Deprecated untyped array: element type unknown, so concatenate all four typed
        # columns (normalized to Array(String)). Element-typed keys take the branch above.
        return type_array_to_membership_array_expression_from_typed_columns(attr_key)

    raise MalformedAttributeException(
        f"Attribute {attr_key.name} has an unknown type: {AttributeKey.Type.Name(attr_key.type)}"
    )


def get_trace_item_type_name(item_type: TraceItemType.ValueType) -> str:
    try:
        full_name = TraceItemType.Name(item_type)

        prefix = "TRACE_ITEM_TYPE_"
        if not full_name.startswith(prefix):
            raise ValueError(f"Unexpected TraceItemType name format: {full_name}")

        return full_name[len(prefix) :].lower()
    except ValueError as e:
        raise ValueError(
            f"Unknown TraceItemType value: {item_type}. Must be a valid TraceItemType enum value."
        ) from e
