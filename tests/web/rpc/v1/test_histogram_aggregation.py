from datetime import timedelta

import pytest
from sentry_protos.snuba.v1.attribute_conditional_aggregation_pb2 import (
    AttributeConditionalAggregation,
)
from sentry_protos.snuba.v1.endpoint_time_series_pb2 import Expression, TimeSeriesRequest
from sentry_protos.snuba.v1.endpoint_trace_item_table_pb2 import (
    Column,
    TraceItemTableRequest,
)
from sentry_protos.snuba.v1.request_common_pb2 import TraceItemType
from sentry_protos.snuba.v1.trace_item_attribute_pb2 import (
    AttributeAggregation,
    AttributeKey,
    AttributeValue,
    ExtrapolationMode,
    Function,
    Reliability,
    StrArray,
)
from sentry_protos.snuba.v1.trace_item_filter_pb2 import (
    AndFilter,
    ComparisonFilter,
    NotFilter,
    OrFilter,
    TraceItemFilter,
)
from sentry_protos.snuba.v1.trace_item_pb2 import AnyValue, ArrayValue

from snuba.datasets.storages.factory import get_writable_storage
from snuba.datasets.storages.storage_key import StorageKey
from snuba.web.rpc.common.exceptions import BadSnubaRPCRequestException
from snuba.web.rpc.common.histogram_aggregation import is_histogram_aggregation
from snuba.web.rpc.v1.endpoint_time_series import EndpointTimeSeries
from snuba.web.rpc.v1.endpoint_trace_item_table import EndpointTraceItemTable
from tests.base import BaseApiTest
from tests.helpers import write_raw_unprocessed_events
from tests.web.rpc.v1.test_utils import BASE_TIME, create_request_meta, gen_item_message

VALUE = AttributeKey(type=AttributeKey.TYPE_DOUBLE, name="sentry.value")
METRIC_NAME = AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.metric_name")
IS_HISTOGRAM = TraceItemFilter(
    comparison_filter=ComparisonFilter(
        key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.metric_type"),
        op=ComparisonFilter.OP_EQUALS,
        value=AttributeValue(val_str="histogram"),
    )
)
META = create_request_meta(
    BASE_TIME, BASE_TIME + timedelta(hours=1), TraceItemType.TRACE_ITEM_TYPE_METRIC
)
AT_LEAST_250 = TraceItemFilter(
    comparison_filter=ComparisonFilter(
        key=VALUE,
        op=ComparisonFilter.OP_GREATER_THAN_OR_EQUALS,
        value=AttributeValue(val_double=250),
    )
)


def _metric_type(
    op: ComparisonFilter.Op.ValueType, value: str | list[str], ignore_case: bool = False
) -> TraceItemFilter:
    return TraceItemFilter(
        comparison_filter=ComparisonFilter(
            key=IS_HISTOGRAM.comparison_filter.key,
            op=op,
            value=(
                AttributeValue(val_str=value)
                if isinstance(value, str)
                else AttributeValue(val_str_array=StrArray(values=value))
            ),
            ignore_case=ignore_case,
        )
    )


def _or(*filters: TraceItemFilter) -> TraceItemFilter:
    return TraceItemFilter(or_filter=OrFilter(filters=filters))


def _not(trace_filter: TraceItemFilter) -> TraceItemFilter:
    return TraceItemFilter(not_filter=NotFilter(filters=[trace_filter]))


METRIC_IS_LATENCY = TraceItemFilter(
    comparison_filter=ComparisonFilter(
        key=METRIC_NAME, op=ComparisonFilter.OP_EQUALS, value=AttributeValue(val_str="latency")
    )
)


PLAIN = TraceItemFilter(
    comparison_filter=ComparisonFilter(
        key=METRIC_NAME, op=ComparisonFilter.OP_EQUALS, value=AttributeValue(val_str="plain")
    )
)


def _value(op: ComparisonFilter.Op.ValueType, value: float) -> TraceItemFilter:
    return TraceItemFilter(
        comparison_filter=ComparisonFilter(key=VALUE, op=op, value=AttributeValue(val_double=value))
    )


def _row(
    metric_name: str,
    value: float,
    attributes: dict[str, AnyValue] | None = None,
    server_sample_rate: float = 1.0,
) -> bytes:
    return gen_item_message(
        start_timestamp=BASE_TIME + timedelta(minutes=1),
        type=TraceItemType.TRACE_ITEM_TYPE_METRIC,
        remove_default_attributes=True,
        server_sample_rate=server_sample_rate,
        attributes={
            "sentry.metric_name": AnyValue(string_value=metric_name),
            "sentry.metric_type": AnyValue(string_value="histogram"),
            "sentry.value": AnyValue(double_value=value),
            **(attributes or {}),
        },
    )


def _array(values: list[float] | list[int]) -> AnyValue:
    return AnyValue(
        array_value=ArrayValue(
            values=[
                AnyValue(int_value=v) if isinstance(v, int) else AnyValue(double_value=v)
                for v in values
            ]
        )
    )


def _histogram(
    metric_name: str,
    buckets: list[tuple[float, float, int]],
    total: float | None = None,
    point_min_max: tuple[float, float] | None = None,
    server_sample_rate: float = 1.0,
) -> bytes:
    """
    A histogram point as Relay writes it, with buckets of (lower, upper, count). Its value is
    the total, or without one, the bucket midpoints' estimate of the sum. Without a min and
    max, Relay uses the outer bucket bounds.
    """
    point_min, point_max = point_min_max or (buckets[0][0], buckets[-1][1])
    attributes = {
        "sentry._internal.bucket_lowers": _array([float(b[0]) for b in buckets]),
        "sentry._internal.bucket_uppers": _array([float(b[1]) for b in buckets]),
        "sentry._internal.bucket_counts": _array([b[2] for b in buckets]),
        "sentry._internal.histogram_count": AnyValue(int_value=sum(b[2] for b in buckets)),
        "sentry._internal.histogram_min": AnyValue(double_value=float(point_min)),
        "sentry._internal.histogram_max": AnyValue(double_value=float(point_max)),
    }
    if total is None:
        total = sum(c * (lower + upper) / 2 for lower, upper, c in buckets)
    return _row(metric_name, total, attributes, server_sample_rate)


def _exemplar(metric_name: str) -> bytes:
    return _row(
        metric_name,
        1000.0,
        {"sentry.metric_type": AnyValue(string_value="histogram_exemplar")},
    )


@pytest.fixture(autouse=False)
def setup_histograms(eap: None, redis_db: None) -> None:
    write_raw_unprocessed_events(
        get_writable_storage(StorageKey("eap_items")),
        [
            # the example point from the design doc, sum 190000, with the outer buckets
            # clamped to the point's min and max like Relay does
            _histogram(
                "latency",
                [(102.4, 250, 900), (250, 500, 80), (500, 712.9, 20)],
                total=190000,
                point_min_max=(102.4, 712.9),
            ),
            _exemplar("latency"),
            # rows without buckets are one observation each
            _row("plain", 10),
            _row("plain", 20),
            _histogram("sampled", [(0, 10, 3)], server_sample_rate=0.5),
            # OTLP's sum is optional, the midpoints estimate it as 2 * 5 + 2 * 15 = 40
            _histogram("no_sum", [(0, 10, 2), (10, 20, 2)]),
        ],
    )


def _histogram_filter(filter: TraceItemFilter | None = None) -> TraceItemFilter:
    if filter is None:
        return IS_HISTOGRAM
    return TraceItemFilter(and_filter=AndFilter(filters=[IS_HISTOGRAM, filter]))


def _column(
    function: Function.ValueType,
    filter: TraceItemFilter | None = None,
    histogram: bool = True,
) -> Column:
    return Column(
        conditional_aggregation=AttributeConditionalAggregation(
            aggregate=function,
            key=VALUE,
            label=Function.Name(function),
            extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_SAMPLE_WEIGHTED,
            filter=_histogram_filter(filter) if histogram else filter,
        ),
    )


def _histogram_count() -> Expression:
    return Expression(
        conditional_aggregation=AttributeConditionalAggregation(
            aggregate=Function.FUNCTION_COUNT,
            key=VALUE,
            label="count",
            extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_SAMPLE_WEIGHTED,
            filter=IS_HISTOGRAM,
        ),
        label="count",
    )


def _table(
    columns: list[Column], filter: TraceItemFilter | None = None
) -> dict[str, dict[str, float]]:
    """Runs a table query grouped by metric name, returning {metric_name: {label: value}}."""
    response = EndpointTraceItemTable().execute(
        TraceItemTableRequest(
            meta=META,
            filter=filter,
            columns=[Column(key=METRIC_NAME), *columns],
            group_by=[METRIC_NAME],
            order_by=[TraceItemTableRequest.OrderBy(column=Column(key=METRIC_NAME))],
            limit=10,
        )
    )
    names = [v.val_str for v in response.column_values[0].results]
    return {
        name: {
            column.attribute_name: column.results[i].val_double
            for column in response.column_values[1:]
        }
        for i, name in enumerate(names)
    }


class TestIsHistogramAggregation:
    def test_filter_pinning_histogram_type(self) -> None:
        assert is_histogram_aggregation(_column(Function.FUNCTION_SUM).conditional_aggregation)

    @pytest.mark.parametrize(
        "trace_filter",
        [
            _metric_type(ComparisonFilter.OP_IN, ["counter", "histogram"]),
            _or(_metric_type(ComparisonFilter.OP_EQUALS, "counter"), IS_HISTOGRAM),
            _metric_type(ComparisonFilter.OP_NOT_EQUALS, "counter"),
            _metric_type(ComparisonFilter.OP_NOT_IN, ["counter", "gauge"]),
            _metric_type(ComparisonFilter.OP_LIKE, "hist%"),
            _metric_type(ComparisonFilter.OP_NOT_LIKE, "count%"),
            _metric_type(ComparisonFilter.OP_EQUALS, "HISTOGRAM", ignore_case=True),
            _not(_metric_type(ComparisonFilter.OP_EQUALS, "counter")),
            # an op it can't evaluate on the metric type, or an OR with another attribute
            _metric_type(ComparisonFilter.OP_REGEXP, "^h"),
            _or(_metric_type(ComparisonFilter.OP_EQUALS, "counter"), METRIC_IS_LATENCY),
        ],
    )
    def test_filter_selecting_histogram_type(self, trace_filter: TraceItemFilter) -> None:
        column = _column(Function.FUNCTION_SUM, trace_filter, histogram=False)
        assert is_histogram_aggregation(column.conditional_aggregation)

    @pytest.mark.parametrize(
        "trace_filter",
        [
            _metric_type(ComparisonFilter.OP_NOT_EQUALS, "histogram"),
            _metric_type(ComparisonFilter.OP_NOT_IN, ["counter", "histogram"]),
            _metric_type(ComparisonFilter.OP_LIKE, "count%"),
            _metric_type(ComparisonFilter.OP_EQUALS, "HISTOGRAM"),
            _not(IS_HISTOGRAM),
            _not(_or(IS_HISTOGRAM, METRIC_IS_LATENCY)),
            TraceItemFilter(
                and_filter=AndFilter(
                    filters=[IS_HISTOGRAM, _metric_type(ComparisonFilter.OP_EQUALS, "counter")]
                )
            ),
            METRIC_IS_LATENCY,
        ],
    )
    def test_filter_excluding_histogram_type(self, trace_filter: TraceItemFilter) -> None:
        column = _column(Function.FUNCTION_SUM, trace_filter, histogram=False)
        assert not is_histogram_aggregation(column.conditional_aggregation)

    def test_other_aggregations(self) -> None:
        assert not is_histogram_aggregation(
            AttributeAggregation(aggregate=Function.FUNCTION_SUM, key=VALUE)
        )
        assert not is_histogram_aggregation(
            _column(Function.FUNCTION_SUM, histogram=False).conditional_aggregation
        )


@pytest.mark.eap
@pytest.mark.redis_db
class TestHistogramAggregation(BaseApiTest):
    def test_bucket_aggregates_match_design_doc_example(self, setup_histograms: None) -> None:
        functions = [
            Function.FUNCTION_COUNT,
            Function.FUNCTION_SUM,
            Function.FUNCTION_AVG,
            Function.FUNCTION_MIN,
            Function.FUNCTION_MAX,
            Function.FUNCTION_P50,
            Function.FUNCTION_P90,
        ]
        result = _table([_column(function) for function in functions])

        # the exemplar row is skipped; count, sum, avg, min and max are exact
        assert result["latency"] == {
            "FUNCTION_COUNT": 1000,
            "FUNCTION_SUM": pytest.approx(190000),
            "FUNCTION_AVG": pytest.approx(190),
            "FUNCTION_MIN": 102.4,
            "FUNCTION_MAX": 712.9,
            # interpolating inside the buckets gives p50 184.4 and p90 250; the points
            # nearest to those are 183.58 and 242.62, truncated to bfloat16
            "FUNCTION_P50": 183,
            "FUNCTION_P90": 242,
        }
        # rows without buckets, and without histogram_min/max, use their value
        assert result["plain"]["FUNCTION_COUNT"] == 2
        assert result["plain"]["FUNCTION_MIN"] == 10
        assert result["plain"]["FUNCTION_MAX"] == 20
        # sampled rows are weighted by their sample rate
        assert result["sampled"]["FUNCTION_COUNT"] == 6
        assert result["sampled"]["FUNCTION_MAX"] == 10
        assert result["sampled"]["FUNCTION_SUM"] == pytest.approx(30)
        # a point without a sum is estimated from its bucket midpoints
        assert result["no_sum"]["FUNCTION_SUM"] == pytest.approx(40)
        assert result["no_sum"]["FUNCTION_AVG"] == pytest.approx(10)

    def test_value_filter_applies_to_bucket_points(self, setup_histograms: None) -> None:
        functions = [
            Function.FUNCTION_COUNT,
            Function.FUNCTION_SUM,
            Function.FUNCTION_MIN,
            Function.FUNCTION_MAX,
            Function.FUNCTION_P50,
        ]
        in_aggregation = _table([_column(function, AT_LEAST_250) for function in functions])
        in_request = _table([_column(function) for function in functions], AT_LEAST_250)

        # every point of the first bucket is below 250, every point of the others passes. The
        # sum adds up the passing points, 80 * 375 + 20 * 606.45
        expected = {
            "FUNCTION_COUNT": 100,
            "FUNCTION_SUM": pytest.approx(42129),
            "FUNCTION_MIN": 262.5,
            "FUNCTION_MAX": pytest.approx(702.255),
            # the 50th of the passing observations is in the 7th point of the second bucket
            "FUNCTION_P50": 412,
        }
        # a filter in the aggregation still groups the rows it skips
        assert in_aggregation["latency"] == expected
        assert in_request == {"latency": expected}

    def test_value_filter_every_point_passes(self, setup_histograms: None) -> None:
        # the point's min is above 100, so it's aggregated whole with its exact sum and bounds
        result = _table(
            [
                _column(function)
                for function in (
                    Function.FUNCTION_COUNT,
                    Function.FUNCTION_SUM,
                    Function.FUNCTION_MIN,
                    Function.FUNCTION_MAX,
                )
            ],
            _value(ComparisonFilter.OP_GREATER_THAN, 100),
        )

        assert result["latency"] == {
            "FUNCTION_COUNT": 1000,
            "FUNCTION_SUM": pytest.approx(190000),
            "FUNCTION_MIN": 102.4,
            "FUNCTION_MAX": 712.9,
        }

    @pytest.mark.parametrize(
        "trace_filter, latency_count, plain_count",
        [
            pytest.param(_not(AT_LEAST_250), 900, 2, id="not"),
            pytest.param(_or(AT_LEAST_250, PLAIN), 100, 2, id="or another attribute"),
            pytest.param(_value(ComparisonFilter.OP_LESS_THAN, 15), 0, 1, id="less than"),
            pytest.param(_value(ComparisonFilter.OP_EQUALS, 20), 0, 1, id="equals"),
            pytest.param(_value(ComparisonFilter.OP_NOT_EQUALS, 20), 1000, 1, id="not equals"),
        ],
    )
    def test_value_filter_combinations(
        self,
        setup_histograms: None,
        trace_filter: TraceItemFilter,
        latency_count: int,
        plain_count: int,
    ) -> None:
        result = _table([_column(Function.FUNCTION_COUNT, trace_filter)])

        assert result.get("latency", {}).get("FUNCTION_COUNT", 0) == latency_count
        assert result["plain"]["FUNCTION_COUNT"] == plain_count

    def test_value_filter_on_time_series(self, setup_histograms: None) -> None:
        response = EndpointTimeSeries().execute(
            TimeSeriesRequest(
                meta=META,
                filter=TraceItemFilter(
                    and_filter=AndFilter(filters=[METRIC_IS_LATENCY, AT_LEAST_250])
                ),
                expressions=[_histogram_count()],
                granularity_secs=3600,
            )
        )

        [data_point] = response.result_timeseries[0].data_points
        assert data_point.data == 100

    def test_value_filter_rejects_aggregations_that_read_histogram_rows(self) -> None:
        # the request filter only keeps histogram rows by their min and max, so an aggregation
        # that reads them as plain rows would count every row whose max passes
        with pytest.raises(BadSnubaRPCRequestException, match="sentry.metric_type"):
            _table(
                [
                    _column(Function.FUNCTION_P95),
                    _column(Function.FUNCTION_COUNT, histogram=False),
                ],
                AT_LEAST_250,
            )

    def test_value_filter_allows_aggregations_that_exclude_histograms(
        self, setup_histograms: None
    ) -> None:
        result = _table(
            [
                _column(Function.FUNCTION_P95),
                _column(
                    Function.FUNCTION_COUNT,
                    _metric_type(ComparisonFilter.OP_NOT_EQUALS, "histogram"),
                    histogram=False,
                ),
            ],
            AT_LEAST_250,
        )

        # only the exemplar row, its value is 1000
        assert result["latency"]["FUNCTION_COUNT"] == 1

    def test_aggregations_without_histogram_type_read_rows(self, setup_histograms: None) -> None:
        result = _table(
            [
                _column(Function.FUNCTION_COUNT, histogram=False),
                _column(Function.FUNCTION_MAX, histogram=False),
            ]
        )

        assert result["latency"]["FUNCTION_COUNT"] == 2
        # the histogram row's sentry.value is its sum, not its buckets' max
        assert result["latency"]["FUNCTION_MAX"] == 190000

    def test_time_series_skips_exemplars_and_confidence(self, setup_histograms: None) -> None:
        response = EndpointTimeSeries().execute(
            TimeSeriesRequest(
                meta=META,
                filter=TraceItemFilter(
                    comparison_filter=ComparisonFilter(
                        key=METRIC_NAME,
                        op=ComparisonFilter.OP_EQUALS,
                        value=AttributeValue(val_str="latency"),
                    )
                ),
                expressions=[_histogram_count()],
                granularity_secs=3600,
            )
        )

        [data_point] = response.result_timeseries[0].data_points
        assert data_point.data == 1000
        # the exemplar row is not a sample
        assert data_point.sample_count == 1
        # the confidence interval math doesn't apply to histogram rows
        assert data_point.reliability == Reliability.RELIABILITY_UNSPECIFIED

    def test_unsupported_function_is_rejected(self) -> None:
        with pytest.raises(BadSnubaRPCRequestException):
            _table([_column(Function.FUNCTION_UNIQ)])
