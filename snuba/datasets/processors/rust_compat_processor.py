from __future__ import annotations

import logging
from datetime import UTC
from typing import Any

import simplejson as json

from snuba.consumers.types import KafkaMessageMetadata
from snuba.datasets.processors import DatasetMessageProcessor
from snuba.processor import InsertBatch, ProcessedMessage, ReplacementBatch
from snuba.state.sentry_options import get_option

logger = logging.getLogger(__name__)


class RustCompatProcessor(DatasetMessageProcessor):
    def __init__(self, processor_name: str):
        import rust_snuba

        self.__process_message = rust_snuba.process_message  # type: ignore[attr-defined]
        self.__processor_name = processor_name

    def process_message(
        self, message: Any, metadata: KafkaMessageMetadata
    ) -> ProcessedMessage | None:
        if self.__processor_name == "EAPItemsProcessor":
            payload = message
        else:
            payload = json.dumps(message).encode("utf8")
        insert_payload, replacement_payload = self.__process_message(
            self.__processor_name,
            payload,
            metadata.partition,
            metadata.offset,
            int(metadata.timestamp.replace(tzinfo=UTC).timestamp() * 1000),
            self.__processor_name == "EAPItemsProcessor"
            and get_option("eap_items_emit_received_at", False),
            self.__processor_name == "EAPItemsProcessor"
            and get_option("eap_items_emit_indexed_environment", False),
        )

        if insert_payload is not None:
            assert replacement_payload is None

            rows = [json.loads(line) for line in insert_payload.rstrip(b"\n").split(b"\n") if line]

            return InsertBatch(
                rows=rows,
                origin_timestamp=None,
                sentry_received_timestamp=None,
            )
        if replacement_payload is not None:
            assert insert_payload is None
            key, values_bytes = replacement_payload

            values = [json.loads(line) for line in values_bytes.rstrip(b"\n").split(b"\n") if line]
            return ReplacementBatch(key=key.decode("utf8"), values=values)
        raise ValueError("unsupported return value from snuba_rust")
