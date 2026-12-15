import abc
import time
from collections.abc import Iterable
from typing import cast
from uuid import UUID

from snuba import environment
from snuba.datasets.entities.entity_key import EntityKey
from snuba.redis import RedisClientType
from snuba.subscriptions.codecs import SubscriptionDataCodec
from snuba.subscriptions.data import PartitionId, SubscriptionData
from snuba.utils.metrics.wrapper import MetricsWrapper

metrics = MetricsWrapper(environment.metrics, "subscription_store")


class SubscriptionDataStore(abc.ABC):
    @abc.abstractmethod
    def create(self, key: UUID, data: SubscriptionData) -> None:
        """
        Creates a `Subscription` in the store. Will overwrite any existing `Subscriptions`
        with the same id.
        """
        pass

    @abc.abstractmethod
    def delete(self, key: UUID) -> None:
        """
        Removes a `Subscription` from the store.
        """
        pass

    @abc.abstractmethod
    def all(self) -> Iterable[tuple[UUID, SubscriptionData]]:
        """
        Fetches all `Subscriptions` from the store
        :return: An iterable of `Subscriptions`.
        """
        pass


class RedisSubscriptionDataStore(SubscriptionDataStore):
    """
    A Redis backed store for subscription data. Stores subscriptions using
    `SubscriptionDataCodec`. Each instance of the store operates on a
    partition of data, defined by the `key` constructor param.
    """

    def __init__(self, client: RedisClientType, entity: EntityKey, partition_id: PartitionId):
        self.client = client
        self.codec = SubscriptionDataCodec(entity)
        self.__key = f"subscriptions:{entity.value}:{partition_id}"

    def create(self, key: UUID, data: SubscriptionData) -> None:
        """
        Stores subscription data in Redis. Will overwrite any existing
        subscriptions with the same id.
        """
        # redis-py types hash fields and values as str, but sends bytes unchanged.
        self.client.hset(self.__key, key.hex.encode("utf-8"), self.codec.encode(data))  # type: ignore[arg-type]

    def delete(self, key: UUID) -> None:
        """
        Removes a subscription from the Redis store.
        """
        self.client.hdel(self.__key, key.hex.encode("utf-8"))  # type: ignore[arg-type]

    def all(self) -> Iterable[tuple[UUID, SubscriptionData]]:
        """
        Fetches all subscriptions from the store.
        :return: An iterable of `Subscriptions`.
        """
        start = time.time()
        res = [
            (UUID(key.decode("utf-8")), self.codec.decode(val))
            for key, val in cast(dict[bytes, bytes], self.client.hgetall(self.__key)).items()
        ]
        fetch_time = time.time() - start

        metrics.timing("all_fetch_time", fetch_time)
        return res
