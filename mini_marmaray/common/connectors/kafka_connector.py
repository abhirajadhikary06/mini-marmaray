"""Kafka source and sink connectors built around small client protocols."""

from __future__ import annotations

import json
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any, Protocol

from mini_marmaray.common.data.avro_payload import AvroPayload
from mini_marmaray.common.sinks.sink import ISink


@dataclass(frozen=True)
class KafkaMessage:
    """A Kafka message containing a serialized record."""

    value: bytes
    offset: int
    topic: str


class KafkaConsumerProtocol(Protocol):
    """Minimal consumer interface required by ``KafkaSource``."""

    def poll_messages(self, max_records: int) -> Iterable[KafkaMessage]: ...


class KafkaProducerProtocol(Protocol):
    """Minimal producer interface required by ``KafkaSink``."""

    def send(self, topic: str, value: bytes, key: bytes | None = None) -> None: ...

    def flush(self) -> None: ...


class KafkaSource:
    """Reads JSON object records from a Kafka consumer."""

    def __init__(
        self,
        consumer: KafkaConsumerProtocol,
        topic: str,
        max_records: int = 100,
        min_offset: int = 0,
    ) -> None:
        self._consumer = consumer
        self._topic = topic
        self._max_records = max_records
        self._min_offset = min_offset
        self.last_offset: int | None = None

    def get_data(self) -> list[dict[str, Any]]:
        """Read up to ``max_records`` JSON objects at or beyond ``min_offset``."""
        records: list[dict[str, Any]] = []
        for message in self._consumer.poll_messages(self._max_records):
            if message.topic != self._topic or message.offset < self._min_offset:
                continue

            record = json.loads(message.value.decode("utf-8"))
            if not isinstance(record, dict):
                raise ValueError("Expected JSON object payload")

            records.append(record)
            self.last_offset = message.offset

        return records


class KafkaSink(ISink):
    """Writes JSON records to a Kafka producer."""

    def __init__(
        self,
        producer: KafkaProducerProtocol,
        topic: str,
        key_field: str | None = None,
    ) -> None:
        self._producer = producer
        self._topic = topic
        self._key_field = key_field

    def write(self, data: Iterable[AvroPayload | dict[str, Any]]) -> None:
        """Serialize records to JSON, send them, and flush the producer."""
        for item in data:
            record = item.data if isinstance(item, AvroPayload) else item
            key_value = record.get(self._key_field) if self._key_field is not None else None
            key = None if key_value is None else str(key_value).encode("utf-8")
            value = json.dumps(record, sort_keys=True).encode("utf-8")
            self._producer.send(self._topic, value, key=key)

        self._producer.flush()
