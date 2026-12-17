import itertools
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
import simplejson as json
from sentry_relay.consts import DataCategory

from snuba.consumers.types import KafkaMessageMetadata
from snuba.datasets.storages.factory import get_writable_storage
from snuba.datasets.storages.storage_key import StorageKey
from snuba.processor import NIL_UUID, InsertBatch
from tests.base import BaseApiTest
from tests.helpers import write_processed_messages


@pytest.mark.clickhouse_db
@pytest.mark.redis_db
class TestLegacyOutcomesApi(BaseApiTest):
    @pytest.fixture
    def test_entity(self) -> str | tuple[str, str]:
        return "outcomes"

    @pytest.fixture
    def test_app(self) -> Any:
        return self.app

    @pytest.fixture(autouse=True)
    def setup_teardown(
        self, clickhouse_db: None, _build_snql_post_methods: Callable[[str], Any]
    ) -> None:
        self.post = _build_snql_post_methods

        self.skew_minutes = 180
        self.skew = timedelta(minutes=self.skew_minutes)
        self.base_time = datetime.utcnow().replace(minute=0, second=0, microsecond=0) - self.skew
        self.storage = get_writable_storage(StorageKey.OUTCOMES_RAW)

    @pytest.fixture(scope="class")
    def get_project_id(self, request: object) -> Callable[[], int]:
        id_iter = itertools.count()
        next(id_iter)  # skip 0
        return lambda: next(id_iter)

    def generate_outcomes(
        self,
        org_id: int,
        project_id: int,
        num_outcomes: int,
        outcome: int,
        time_since_base: timedelta,
        category: int | None,
        quantity: int | None = None,
    ) -> None:
        outcomes = []
        for _ in range(num_outcomes):
            message = {
                "project_id": project_id,
                "event_id": uuid.uuid4().hex,
                "timestamp": (self.base_time + time_since_base).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                "org_id": org_id,
                "reason": None,
                "key_id": 1,
                "outcome": outcome,
                "category": category,
                "quantity": quantity,
            }
            if message["category"] is None:
                del message["category"]  # for testing None category case
            if message["quantity"] is None:
                del message["quantity"]  # for testing None quantity case
            processed = (
                self.storage.get_table_writer()
                .get_stream_loader()
                .get_processor()
                .process_message(
                    message,
                    KafkaMessageMetadata(0, 0, self.base_time),
                )
            )
            if processed:
                outcomes.append(processed)

        write_processed_messages(self.storage, outcomes)

    def format_time(self, time: datetime) -> str:
        return time.replace(tzinfo=UTC).isoformat()

    def test_happy_path_querying(self, get_project_id: Callable[[], int]) -> None:
        project_id = get_project_id()
        other_project_id = get_project_id()
        # the outcomes we are going to query; multiple project over multiple times
        self.generate_outcomes(
            org_id=1,
            project_id=project_id,
            num_outcomes=5,
            outcome=0,
            time_since_base=timedelta(minutes=1),
            category=DataCategory.ERROR,
        )
        self.generate_outcomes(
            org_id=1,
            project_id=project_id,
            num_outcomes=5,
            outcome=0,
            time_since_base=timedelta(minutes=30),
            category=DataCategory.TRANSACTION,
        )
        self.generate_outcomes(
            org_id=1,
            project_id=other_project_id,
            num_outcomes=10,
            outcome=0,
            time_since_base=timedelta(minutes=30),
            category=DataCategory.SECURITY,
        )
        self.generate_outcomes(
            org_id=1,
            project_id=project_id,
            num_outcomes=10,
            outcome=0,
            time_since_base=timedelta(minutes=61),
            category=None,
        )

        # outcomes for a different outcome
        self.generate_outcomes(
            org_id=1,
            project_id=project_id,
            num_outcomes=1,
            outcome=1,
            time_since_base=timedelta(minutes=1),
            category=DataCategory.ERROR,
        )

        # outcomes outside the time range we are going to request
        self.generate_outcomes(
            org_id=1,
            project_id=project_id,
            num_outcomes=1,
            outcome=0,
            time_since_base=timedelta(minutes=(self.skew_minutes + 60)),
            category=DataCategory.ERROR,
        )

        from_date = self.format_time(self.base_time - self.skew)
        to_date = self.format_time(self.base_time + self.skew)

        response = self.post(
            json.dumps(
                {
                    "dataset": "outcomes",
                    "aggregations": [["sum", "times_seen", "aggregate"]],
                    "from_date": from_date,
                    "selected_columns": [],
                    "to_date": to_date,
                    "organization": 1,
                    "conditions": [
                        ["outcome", "=", 0],
                        ["project_id", "IN", [project_id, other_project_id]],
                        ["timestamp", ">", from_date],
                        ["timestamp", "<=", to_date],
                    ],
                    "groupby": ["project_id", "time"],
                    "tenant_ids": {"referrer": "test", "organization_id": 1},
                }
            ),
        )

        data = json.loads(response.data)
        assert response.status_code == 200
        assert len(data["data"]) == 3
        assert all(row["aggregate"] == 10 for row in data["data"])
        assert sorted([row["project_id"] for row in data["data"]]) == [
            project_id,
            project_id,
            other_project_id,
        ]

    def test_category_quantity_sum_querying(self, get_project_id: Callable[[], int]) -> None:
        project_id = get_project_id()
        self.generate_outcomes(
            org_id=1,
            project_id=project_id,
            num_outcomes=1,
            outcome=0,
            category=DataCategory.ERROR,
            time_since_base=timedelta(minutes=30),
        )
        self.generate_outcomes(
            org_id=1,
            project_id=project_id,
            num_outcomes=1,
            outcome=0,
            category=None,  # should be counted as an Error
            time_since_base=timedelta(minutes=30),
        )
        self.generate_outcomes(
            org_id=1,
            project_id=project_id,
            num_outcomes=1,
            outcome=0,
            category=DataCategory.SECURITY,
            time_since_base=timedelta(minutes=30),
        )
        self.generate_outcomes(
            org_id=1,
            project_id=project_id,
            num_outcomes=1,
            outcome=0,
            category=DataCategory.TRANSACTION,
            time_since_base=timedelta(minutes=30),
        )
        self.generate_outcomes(
            org_id=1,
            project_id=project_id,
            num_outcomes=1,
            outcome=0,
            quantity=6,
            category=DataCategory.SESSION,
            time_since_base=timedelta(minutes=30),
        )
        self.generate_outcomes(
            org_id=1,
            project_id=project_id,
            num_outcomes=1,
            outcome=0,
            quantity=4,
            category=DataCategory.SESSION,
            time_since_base=timedelta(minutes=30),
        )
        self.generate_outcomes(
            org_id=1,
            project_id=project_id,
            num_outcomes=1,
            outcome=0,
            category=DataCategory.ATTACHMENT,
            quantity=65536,
            time_since_base=timedelta(minutes=30),
        )
        self.generate_outcomes(
            org_id=1,
            project_id=project_id,
            num_outcomes=1,
            outcome=0,
            category=DataCategory.ATTACHMENT,
            quantity=16384,
            time_since_base=timedelta(minutes=30),
        )

        from_date = self.format_time(self.base_time - self.skew)
        to_date = self.format_time(self.base_time + self.skew)

        response = self.post(
            json.dumps(
                {
                    "dataset": "outcomes",
                    "aggregations": [
                        ["sum", "times_seen", "times_seen"],
                        ["sum", "quantity", "quantity_sum"],
                    ],
                    "from_date": from_date,
                    "selected_columns": [],
                    "to_date": to_date,
                    "organization": 1,
                    "conditions": [
                        ["timestamp", ">", from_date],
                        ["timestamp", "<=", to_date],
                        ["project_id", "=", project_id],
                    ],
                    "groupby": ["category"],
                    "tenant_ids": {"referrer": "test", "organization_id": 1},
                }
            ),
        )

        data = json.loads(response.data)
        assert response.status_code == 200
        assert len(data["data"]) == 5
        correct_data = [
            {"category": DataCategory.ERROR, "times_seen": 2, "quantity_sum": 2},
            {"category": DataCategory.TRANSACTION, "times_seen": 1, "quantity_sum": 1},
            {"category": DataCategory.SECURITY, "times_seen": 1, "quantity_sum": 1},
            {
                "category": DataCategory.ATTACHMENT,
                "times_seen": 2,
                "quantity_sum": (65536 + 16384),
            },
            {
                "category": DataCategory.SESSION,
                "times_seen": 2,
                "quantity_sum": (6 + 4),
            },
        ]
        assert data["data"] == correct_data


@pytest.mark.clickhouse_db
@pytest.mark.redis_db
class TestOutcomesAPI(BaseApiTest):
    def post(self, url: str, data: str) -> Any:
        return self.app.post(url, data=data, headers={"referer": "test"})

    @pytest.fixture(scope="class")
    def get_project_id(self, request: object) -> Callable[[], int]:
        id_iter = itertools.count()
        next(id_iter)  # skip 0
        return lambda: next(id_iter)

    def generate_outcomes(
        self,
        org_id: int,
        project_id: int,
        num_outcomes: int,
        outcome: int,
        time_since_base: timedelta,
        category: int | None,
        quantity: int | None = None,
    ) -> None:
        outcomes = []
        for _ in range(num_outcomes):
            message = {
                "project_id": project_id,
                "event_id": uuid.uuid4().hex,
                "timestamp": (self.base_time + time_since_base).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                "org_id": org_id,
                "reason": None,
                "key_id": 1,
                "outcome": outcome,
                "category": category,
                "quantity": quantity,
            }
            if message["category"] is None:
                del message["category"]  # for testing None category case
            if message["quantity"] is None:
                del message["quantity"]  # for testing None quantity case
            processed = (
                self.storage.get_table_writer()
                .get_stream_loader()
                .get_processor()
                .process_message(
                    message,
                    KafkaMessageMetadata(0, 0, self.base_time),
                )
            )
            if processed:
                outcomes.append(processed)

        write_processed_messages(self.storage, outcomes)

    def format_time(self, time: datetime) -> str:
        return time.replace(tzinfo=UTC).isoformat()

    @pytest.fixture(autouse=True)
    def setup_teardown(self, clickhouse_db: None) -> None:
        self.skew = timedelta(minutes=180)
        self.base_time = datetime.utcnow().replace(minute=0, second=0, microsecond=0) - timedelta(
            minutes=180
        )
        self.next_time = datetime.utcnow().replace(minute=0, second=0, microsecond=0) + timedelta(
            minutes=180
        )
        self.storage = get_writable_storage(StorageKey.OUTCOMES_RAW)

    def test_virtual_time_column(self, get_project_id: Callable[[], int]) -> None:
        project_id = get_project_id()
        self.generate_outcomes(
            org_id=2,
            project_id=project_id,
            num_outcomes=5,
            outcome=0,
            time_since_base=timedelta(minutes=1),
            category=DataCategory.ERROR,
        )
        self.generate_outcomes(
            org_id=2,
            project_id=project_id,
            num_outcomes=5,
            outcome=0,
            time_since_base=timedelta(minutes=30),
            category=DataCategory.TRANSACTION,
        )
        self.generate_outcomes(
            org_id=1,
            project_id=project_id,
            num_outcomes=3,
            outcome=0,
            time_since_base=timedelta(minutes=30),
            category=DataCategory.TRANSACTION_INDEXED,
        )
        self.generate_outcomes(
            org_id=2,
            project_id=project_id,
            num_outcomes=10,
            outcome=0,
            time_since_base=timedelta(minutes=61),
            category=None,
        )
        self.generate_outcomes(
            org_id=2,
            project_id=project_id,
            num_outcomes=1,
            outcome=1,
            time_since_base=timedelta(minutes=1),
            category=DataCategory.ERROR,
        )

        response = self.post(
            "/outcomes/snql",
            data=json.dumps(
                {
                    "query": f"""MATCH (outcomes )
                    SELECT sum(times_seen) AS aggregate BY time
                    WHERE org_id = 2
                    AND project_id IN tuple({project_id})
                    AND outcome = 0
                    AND timestamp >= toDateTime('{self.base_time.isoformat()}')
                    AND timestamp < toDateTime('{self.next_time.isoformat()}')
                    GRANULARITY 60
                    """,
                    "dataset": "outcomes",
                    "tenant_ids": {"referrer": "test", "organization_id": 1},
                }
            ),
        )
        data = json.loads(response.data)
        assert response.status_code == 200
        assert len(data["data"]) == 2
        assert all(row["aggregate"] == 10 for row in data["data"])


@pytest.mark.clickhouse_db
@pytest.mark.redis_db
class TestLlmProxyCostAPI(BaseApiTest):
    resource = str(uuid.UUID(int=1))
    group = str(uuid.UUID(int=2))
    other_group = str(uuid.UUID(int=3))
    first_run = str(uuid.UUID(int=4))
    second_run = str(uuid.UUID(int=5))
    third_run = str(uuid.UUID(int=6))
    standalone = str(uuid.UUID(int=7))

    @pytest.fixture(autouse=True)
    def seed_costs(self, clickhouse_db: None) -> None:
        now = datetime.now(UTC).replace(microsecond=0)
        self.start = now - timedelta(hours=1)
        self.end = now + timedelta(hours=1)
        base = {"timestamp": now, "org_id": 1}
        first = {
            **base,
            "litellm_call_id": "provider-call",
            "prompt_tokens": 42,
            "completion_tokens": 17,
            "cache_read_tokens": 5,
            "cache_write_tokens": 2,
            "attribution_id": self.resource,
            "run_group_id": self.group,
            "run_id": self.first_run,
            "total_cost_usd": 0.25,
        }
        rows = [
            first,
            {
                **base,
                "attribution_id": self.resource,
                "run_group_id": self.group,
                "run_id": self.second_run,
                "total_cost_usd": 0.5,
            },
            {
                **base,
                "attribution_id": self.resource,
                "run_group_id": self.other_group,
                "run_id": self.third_run,
                "total_cost_usd": 0.125,
            },
            {
                **base,
                "attribution_id": NIL_UUID,
                "run_group_id": self.standalone,
                "run_id": self.standalone,
                "total_cost_usd": 1,
            },
            {**base, "total_cost_usd": 2},
            {**first, "timestamp": self.end, "total_cost_usd": 4},
            {**first, "org_id": 2, "total_cost_usd": 8},
        ]
        write_processed_messages(
            get_writable_storage(StorageKey.LLM_PROXY_COST_RAW),
            [InsertBatch(rows=rows, origin_timestamp=None)],
        )

    def query(
        self, select: str, where: str = "org_id = 1", *, expected_status: int = 200
    ) -> dict[str, Any]:
        response = self.app.post(
            "/outcomes/snql",
            headers={"referer": "test"},
            data=json.dumps(
                {
                    "query": f"""MATCH (llm_proxy_cost_raw)
                        SELECT {select}
                        WHERE {where}
                        AND timestamp >= toDateTime('{self.start.isoformat()}')
                        AND timestamp < toDateTime('{self.end.isoformat()}')""",
                    "dataset": "outcomes",
                    "tenant_ids": {"referrer": "test", "organization_id": 1},
                }
            ),
        )
        assert response.status_code == expected_status, response.data
        data: dict[str, Any] = json.loads(response.data)
        return data

    def test_call_details_are_scoped_to_organization(self) -> None:
        result = self.query(
            "org_id, attribution_id, run_group_id, run_id, litellm_call_id, total_cost_usd, "
            "prompt_tokens, completion_tokens, cache_read_tokens, cache_write_tokens",
            f"org_id = 1 AND run_id = '{self.first_run}'",
        )
        assert result["data"] == [
            {
                "org_id": 1,
                "attribution_id": self.resource,
                "run_group_id": self.group,
                "run_id": self.first_run,
                "litellm_call_id": "provider-call",
                "total_cost_usd": 0.25,
                "prompt_tokens": 42,
                "completion_tokens": 17,
                "cache_read_tokens": 5,
                "cache_write_tokens": 2,
            }
        ]

    @pytest.mark.parametrize(
        "column, value, expected",
        [
            ("attribution_id", resource, {resource: 0.875, NIL_UUID: 3}),
            ("run_group_id", group, {group: 0.75, other_group: 0.125, standalone: 1, NIL_UUID: 2}),
            (
                "run_id",
                first_run,
                {
                    first_run: 0.25,
                    second_run: 0.5,
                    third_run: 0.125,
                    standalone: 1,
                    NIL_UUID: 2,
                },
            ),
        ],
    )
    def test_cost_by_id(self, column: str, value: str, expected: dict[str, float]) -> None:
        grouped = self.query(f"sum(total_cost_usd) AS cost BY {column}")
        assert {row[column]: row["cost"] for row in grouped["data"]} == expected

        filtered = self.query("sum(total_cost_usd) AS cost", f"org_id = 1 AND {column} = '{value}'")
        assert filtered["data"] == [{"cost": expected[value]}]

    def test_total_includes_unknown_costs(self) -> None:
        assert self.query("sum(total_cost_usd) AS cost")["data"] == [{"cost": 3.875}]

    def test_run_group_requires_organization_filter(self) -> None:
        result = self.query(
            "sum(total_cost_usd) AS cost", f"run_group_id = '{self.group}'", expected_status=400
        )
        assert result["error"]["type"] == "invalid_query"
        assert "org_id" in result["error"]["message"]
