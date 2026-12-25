"""Optional kafka-python adapters for the Kafka connector protocols."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from mini_marmaray.common.connectors.kafka_connector import (
    KafkaConsumerProtocol,
    KafkaMessage,
    KafkaProducerProtocol,
)


class KafkaPythonConsumerAdapter(KafkaConsumerProtocol):
    """Adapt kafka-python's consumer API to ``KafkaConsumerProtocol``."""

    def __init__(self, consumer: Any, *, poll_timeout_ms: int = 1000) -> None:
        if poll_timeout_ms < 0:
            raise ValueError("poll_timeout_ms must be non-negative")
        self._consumer = consumer
        self._poll_timeout_ms = poll_timeout_ms

    def poll_messages(self, max_records: int) -> list[KafkaMessage]:
        if max_records <= 0:
            return []

        batches = self._consumer.poll(
            timeout_ms=self._poll_timeout_ms,
            max_records=max_records,
        )
        messages: list[KafkaMessage] = []
        for batch in batches.values():
            for message in batch:
                if message.value is None:
                    raise ValueError("Kafka tombstone messages cannot be decoded as JSON records")
                messages.append(
                    KafkaMessage(
                        value=message.value,
                        offset=message.offset,
                        topic=message.topic,
                        partition=message.partition,
                    )
                )
        return messages

    def close(self) -> None:
        """Close the underlying Kafka consumer."""
        self._consumer.close()

    def commit(self) -> None:
        """Commit the consumer's current offsets after downstream processing succeeds."""
        self._consumer.commit()


class KafkaPythonProducerAdapter(KafkaProducerProtocol):
    """Adapt kafka-python's producer API and surface asynchronous delivery errors."""

    def __init__(self, producer: Any) -> None:
        self._producer = producer
        self._pending: list[Any] = []

    def send(self, topic: str, value: bytes, key: bytes | None = None) -> None:
        self._pending.append(self._producer.send(topic, value=value, key=key))

    def flush(self) -> None:
        pending = self._pending
        self._pending = []
        self._producer.flush()
        for future in pending:
            future.get()

    def close(self) -> None:
        """Flush pending deliveries and close the underlying producer."""
        try:
            self.flush()
        finally:
            self._producer.close()


def create_kafka_consumer(
    topic: str,
    *,
    bootstrap_servers: str | Sequence[str],
    group_id: str,
    poll_timeout_ms: int = 1000,
    **options: Any,
) -> KafkaPythonConsumerAdapter:
    """Create a kafka-python consumer with ``topic`` subscribed.

    Pass kafka-python options such as ``security_protocol`` and ``sasl_mechanism``
    through ``options``. Value deserialization must remain disabled because
    ``KafkaSource`` expects JSON bytes.
    """
    try:
        from kafka import KafkaConsumer  # type: ignore[import-not-found, import-untyped]
    except ImportError as exc:
        raise ImportError(
            "kafka-python is required for Kafka adapters; "
            "install with `pip install 'mini-marmaray[kafka]'`"
        ) from exc

    options.setdefault("enable_auto_commit", False)
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        group_id=group_id,
        **options,
    )
    return KafkaPythonConsumerAdapter(consumer, poll_timeout_ms=poll_timeout_ms)


def create_kafka_producer(
    *,
    bootstrap_servers: str | Sequence[str],
    **options: Any,
) -> KafkaPythonProducerAdapter:
    """Create a kafka-python producer with caller-supplied authentication options."""
    try:
        from kafka import KafkaProducer  # type: ignore[import-not-found, import-untyped]
    except ImportError as exc:
        raise ImportError(
            "kafka-python is required for Kafka adapters; "
            "install with `pip install 'mini-marmaray[kafka]'`"
        ) from exc

    producer = KafkaProducer(bootstrap_servers=bootstrap_servers, **options)
    return KafkaPythonProducerAdapter(producer)
