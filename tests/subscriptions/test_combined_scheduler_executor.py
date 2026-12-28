import time
import uuid
from contextlib import closing
from datetime import datetime
from pathlib import Path
from unittest import mock

import pytest
from arroyo.backends.kafka import KafkaProducer
from arroyo.types import BrokerValue, Message, Partition, Topic
from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import (  # type: ignore[attr-defined]  # NewTopic lacks explicit re-export
    AdminClient,
    NewTopic,
)

from snuba.datasets.entities.entity_key import EntityKey
from snuba.datasets.entities.factory import get_entity
from snuba.datasets.factory import get_dataset
from snuba.redis import RedisClientKey, get_redis_client
from snuba.subscriptions.combined_scheduler_executor import (
    CombinedSchedulerExecutorFactory,
)
from snuba.subscriptions.data import PartitionId, SnQLSubscriptionData
from snuba.subscriptions.store import RedisSubscriptionDataStore
from snuba.subscriptions.types import Interval
from snuba.subscriptions.utils import Tick
from snuba.utils.streams.configuration_builder import (
    build_kafka_producer_configuration,
    get_default_kafka_configuration,
)
from snuba.utils.streams.topics import Topic as SnubaTopic
from tests.backends.metrics import TestingMetricsBackend

redis_client = get_redis_client(RedisClientKey.SUBSCRIPTION_STORE)

# test_executor_consumer reads the first message on the events results topic
# and expects its own result, so this test publishes to a topic of its own.
RESULT_TOPIC = "events-subscription-results-combined-test"


def create_result_topic() -> None:
    admin_client = AdminClient(get_default_kafka_configuration())
    new_topic = NewTopic(RESULT_TOPIC, num_partitions=1, replication_factor=1)
    for future in admin_client.create_topics([new_topic], operation_timeout=1).values():
        try:
            future.result()
        except KafkaException as err:
            if err.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise


def create_subscription() -> None:
    store = RedisSubscriptionDataStore(redis_client, EntityKey.EVENTS, PartitionId(0))
    entity = get_entity(EntityKey.EVENTS)
    store.create(
        uuid.uuid4(),
        SnQLSubscriptionData(
            project_id=1,
            time_window_sec=60,
            resolution_sec=60,
            query="MATCH (events) SELECT count()",
            entity=entity,
            metadata={},
        ),
    )


@pytest.mark.redis_db
@pytest.mark.clickhouse_db
def test_combined_scheduler_and_executor(tmpdir: Path) -> None:
    create_result_topic()
    create_subscription()
    epoch = datetime(1970, 1, 1)

    topic = Topic("snuba-commit-log")
    partitions = {Partition(topic, 0): 0}
    partition = Partition(topic, 0)
    commit = mock.Mock()

    producer = KafkaProducer(
        build_kafka_producer_configuration(SnubaTopic.SUBSCRIPTION_RESULTS_EVENTS)
    )

    with closing(producer):
        factory = CombinedSchedulerExecutorFactory(
            dataset=get_dataset("events"),
            entity_names=["events"],
            partitions=1,
            total_concurrent_queries=2,
            producer=producer,
            metrics=TestingMetricsBackend(),
            stale_threshold_seconds=None,
            result_topic=RESULT_TOPIC,
            schedule_ttl=60,
            health_check_file=str(tmpdir / ("health.txt")),
        )

        strategy = factory.create_with_partitions(commit, partitions)

        message = Message(
            BrokerValue(
                Tick(
                    0,
                    offsets=Interval(1, 3),
                    timestamps=Interval(epoch.timestamp(), epoch.timestamp() + 60),
                ),
                partition,
                4,
                epoch,
            )
        )
        strategy.submit(message)

        # Wait for the query to be executed and the result message produced
        for _i in range(10):
            time.sleep(0.5)
            strategy.poll()
            if commit.call_count == 2:
                break

        assert (tmpdir / "health.txt").exists()
        strategy.close()
        strategy.join()


@pytest.mark.redis_db
def test_combined_scheduler_commits_when_no_subscriptions() -> None:
    epoch = datetime.now()

    topic = Topic("snuba-commit-log")
    partitions = {Partition(topic, 0): 0}
    partition = Partition(topic, 0)
    commit = mock.Mock()

    factory = CombinedSchedulerExecutorFactory(
        dataset=get_dataset("events"),
        entity_names=["events"],
        partitions=1,
        total_concurrent_queries=2,
        producer=mock.Mock(),
        metrics=TestingMetricsBackend(),
        stale_threshold_seconds=None,
        result_topic="events-subscription-results",
        schedule_ttl=60,
    )

    strategy = factory.create_with_partitions(commit, partitions)

    message = Message(
        BrokerValue(
            Tick(
                0,
                offsets=Interval(1, 3),
                timestamps=Interval(epoch.timestamp(), epoch.timestamp() + 60),
            ),
            partition,
            4,
            epoch,
        )
    )
    strategy.submit(message)

    # Empty ticks commit through the executor chain on poll so they stay ordered
    # behind any in-flight subscription queries.
    for _ in range(5):
        strategy.poll()
        if any(call.args and call.args[0] == {partition: 5} for call in commit.call_args_list):
            break

    assert any(call.args and call.args[0] == {partition: 5} for call in commit.call_args_list)

    strategy.close()
    strategy.join()
