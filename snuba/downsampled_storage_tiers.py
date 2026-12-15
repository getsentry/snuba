from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from enum import IntEnum

from google.protobuf.timestamp_pb2 import Timestamp as TimestampProto


class Tier(IntEnum):
    TIER_NO_TIER = -1
    TIER_1 = 1
    TIER_8 = 8
    TIER_64 = 64
    TIER_512 = 512

    @classmethod
    def valid_tiers(cls) -> list[Tier]:
        return [tier for tier in cls if tier > 0]

    def lower(self) -> Tier:
        ladder = self.valid_tiers()
        if self not in ladder:
            return Tier.TIER_1
        max_idx = len(ladder) - 1
        self_idx = ladder.index(self)
        next_idx = min(self_idx + 1, max_idx)

        return ladder[next_idx]


@dataclass
class TimeWindow:
    start_timestamp: TimestampProto
    end_timestamp: TimestampProto

    def length_hours(self) -> float:
        return (self.end_timestamp.seconds - self.start_timestamp.seconds) / 3600

    def __repr__(self) -> str:
        start = datetime.fromtimestamp(self.start_timestamp.seconds, tz=UTC).strftime(
            "%Y-%m-%d %H:%M:%S"
        )
        end = datetime.fromtimestamp(self.end_timestamp.seconds, tz=UTC).strftime(
            "%Y-%m-%d %H:%M:%S"
        )

        return f"TimeWindow(start={start}, end={end})"
