from abc import ABC, abstractmethod
from collections.abc import MutableMapping
from typing import Any

from snuba.downsampled_storage_tiers import Tier
from snuba.state.quota import ResourceQuota


class QuerySettings(ABC):
    """
    Settings that apply to how the query in the request should be run.
    The settings provided in this class do not directly affect the SQL statement that will be created
    (i.e. they do not directly appear in the SQL statement).
    They can indirectly affect the SQL statement that will be formed. For example, `turbo` affects
    the formation of the query for projects, but it doesn't appear in the SQL statement.
    """

    referrer: str
    organization_id: int | None

    @abstractmethod
    def get_turbo(self) -> bool:
        pass

    @abstractmethod
    def get_consistent(self) -> bool:
        pass

    @abstractmethod
    def get_debug(self) -> bool:
        pass

    @abstractmethod
    def get_dry_run(self) -> bool:
        pass

    @abstractmethod
    def get_legacy(self) -> bool:
        pass

    @abstractmethod
    def get_resource_quota(self) -> ResourceQuota | None:
        pass

    @abstractmethod
    def set_resource_quota(self, quota: ResourceQuota) -> None:
        pass

    @abstractmethod
    def get_clickhouse_settings(self) -> MutableMapping[str, Any]:
        pass

    @abstractmethod
    def set_clickhouse_settings(self, settings: MutableMapping[str, Any]) -> None:
        pass

    @abstractmethod
    def push_clickhouse_setting(self, key: str, value: Any) -> None:
        pass

    @abstractmethod
    def get_asynchronous(self) -> bool:
        pass

    @abstractmethod
    def get_apply_default_subscriptable_mapping(self) -> bool:
        pass

    @abstractmethod
    def get_skip_transform_order_by(self) -> bool:
        pass

    @abstractmethod
    def get_skip_result_cache(self) -> bool:
        pass


# TODO: I don't like that there are two different classes for the same thing
# this could probably be replaces with a `source` attribute on the class
class HTTPQuerySettings(QuerySettings):
    """
    Settings that are applied to all Requests initiated via the HTTP api. Allows
    parameters to be customized, defaults to using global rate limits and allows
    additional rate limits to be added.
    """

    def __init__(
        self,
        turbo: bool = False,
        consistent: bool = False,
        debug: bool = False,
        dry_run: bool = False,
        # TODO: is this flag still relevant?
        legacy: bool = False,
        referrer: str = "unknown",
        asynchronous: bool = False,
        apply_default_subscriptable_mapping: bool = True,
        skip_transform_order_by: bool = False,
        organization_id: int | None = None,
    ) -> None:
        super().__init__()
        self.__tier = Tier.TIER_NO_TIER
        self.__record_query_duration = False
        self.__turbo = turbo
        self.__consistent = consistent
        self.__debug = debug
        self.__dry_run = dry_run
        self.__legacy = legacy
        self.__resource_quota: ResourceQuota | None = None
        self.__clickhouse_settings: MutableMapping[str, Any] = {}
        self.referrer = referrer
        self.organization_id = organization_id
        self.__asynchronous = asynchronous
        self.__apply_default_subscriptable_mapping = apply_default_subscriptable_mapping
        self.__skip_transform_order_by = skip_transform_order_by
        self.__skip_result_cache = False

    def get_turbo(self) -> bool:
        return self.__turbo

    def get_consistent(self) -> bool:
        return self.__consistent

    def get_debug(self) -> bool:
        return self.__debug

    def get_dry_run(self) -> bool:
        return self.__dry_run

    def get_legacy(self) -> bool:
        return self.__legacy

    def get_resource_quota(self) -> ResourceQuota | None:
        return self.__resource_quota

    def set_resource_quota(self, quota: ResourceQuota) -> None:
        self.__resource_quota = quota

    def get_clickhouse_settings(self) -> MutableMapping[str, Any]:
        return self.__clickhouse_settings

    def set_clickhouse_settings(self, settings: MutableMapping[str, Any]) -> None:
        self.__clickhouse_settings = settings

    def push_clickhouse_setting(self, key: str, value: Any) -> None:
        self.__clickhouse_settings[key] = value

    def get_asynchronous(self) -> bool:
        return self.__asynchronous

    def get_apply_default_subscriptable_mapping(self) -> bool:
        return self.__apply_default_subscriptable_mapping

    def get_skip_transform_order_by(self) -> bool:
        return self.__skip_transform_order_by

    def set_skip_transform_order_by(self, value: bool) -> None:
        self.__skip_transform_order_by = value

    def get_skip_result_cache(self) -> bool:
        return self.__skip_result_cache

    def set_skip_result_cache(self, value: bool) -> None:
        """Skip the read-through Redis result cache, for queries whose results
        are too large to be worth caching and are almost never repeated."""
        self.__skip_result_cache = value

    """
    Tiers indicate which storage tier to direct the query to. This is used by the TimeSeriesEndpoint and the TraceItemTableEndpoint
    in EAP.
    """

    def set_sampling_tier(self, tier: Tier) -> None:
        self.__tier = tier

    def get_sampling_tier(self) -> Tier:
        return self.__tier


class OutcomesQuerySettings(HTTPQuerySettings):
    def __init__(self, use_daily: bool = False):
        super().__init__()
        self.__use_daily = use_daily

    def get_use_daily(self) -> bool:
        return self.__use_daily


class SubscriptionQuerySettings(QuerySettings):
    """
    Settings that are applied to Requests initiated via Subscriptions. Hard code most
    parameters and skips all rate limiting.
    """

    def __init__(
        self,
        consistent: bool = True,
        team: str = "workflow",
        feature: str = "subscription",
        app_id: str = "default",
        referrer: str = "subscription",
        organization_id: int | None = None,
    ) -> None:
        self.__consistent = consistent
        self.__team = team
        self.__feature = feature
        self.__app_id = app_id
        self.referrer = referrer
        self.organization_id = organization_id
        self.__clickhouse_settings: MutableMapping[str, Any] = {}

    def get_turbo(self) -> bool:
        return False

    def get_consistent(self) -> bool:
        return self.__consistent

    def get_debug(self) -> bool:
        return False

    def get_dry_run(self) -> bool:
        return False

    def get_legacy(self) -> bool:
        return False

    def get_team(self) -> str:
        return self.__team

    def get_app_id(self) -> str:
        return self.__app_id

    def get_feature(self) -> str:
        return self.__feature

    def get_resource_quota(self) -> ResourceQuota | None:
        return None

    def set_resource_quota(self, quota: ResourceQuota) -> None:
        pass

    def get_clickhouse_settings(self) -> MutableMapping[str, Any]:
        return self.__clickhouse_settings

    def set_clickhouse_settings(self, settings: MutableMapping[str, Any]) -> None:
        self.__clickhouse_settings = settings

    def push_clickhouse_setting(self, key: str, value: Any) -> None:
        self.__clickhouse_settings[key] = value

    def get_asynchronous(self) -> bool:
        return False

    def get_apply_default_subscriptable_mapping(self) -> bool:
        return True

    def get_skip_transform_order_by(self) -> bool:
        return False

    def get_skip_result_cache(self) -> bool:
        return False
