"""Unit tests for KafkaSource and KafkaSink connectors."""

import json

import pytest

from mini_marmaray.common.connectors import KafkaMessage, KafkaSink, KafkaSource


class FakeKafkaConsumer:
    def __init__(self, messages: list[KafkaMessage]) -> None:
        self._messages = messages

    def poll_messages(self, max_records: int) -> list[KafkaMessage]:
        return self._messages[:max_records]


class FakeKafkaProducer:
    def __init__(self) -> None:
        self.sent: list[tuple[str, bytes, bytes | None]] = []
        self.flushed = False

    def send(self, topic: str, value: bytes, key: bytes | None = None) -> None:
        self.sent.append((topic, value, key))

    def flush(self) -> None:
        self.flushed = True


def test_kafka_source_reads_from_min_offset_and_tracks_last_offset() -> None:
    consumer = FakeKafkaConsumer(
        [
            KafkaMessage(value=b'{"id": 1}', offset=0, topic="events"),
            KafkaMessage(value=b'{"id": 2}', offset=1, topic="events"),
            KafkaMessage(value=b'{"id": 3}', offset=2, topic="events"),
        ]
    )
    source = KafkaSource(consumer=consumer, topic="events", max_records=10, min_offset=1)

    records = source.get_data()

    assert records == [{"id": 2}, {"id": 3}]
    assert source.last_offset == 2


def test_kafka_source_rejects_non_object_json() -> None:
    consumer = FakeKafkaConsumer([KafkaMessage(value=b"[1, 2, 3]", offset=0, topic="events")])
    source = KafkaSource(consumer=consumer, topic="events")

    with pytest.raises(ValueError, match="Expected JSON object payload"):
        source.get_data()


def test_kafka_sink_serializes_with_key_and_flushes() -> None:
    producer = FakeKafkaProducer()
    sink = KafkaSink(producer=producer, topic="events", key_field="id")

    sink.write([{"id": 10, "name": "alpha"}, {"id": 20, "name": "beta"}])

    assert producer.flushed is True
    assert len(producer.sent) == 2
    assert producer.sent[0] == (
        "events",
        json.dumps({"id": 10, "name": "alpha"}, sort_keys=True).encode("utf-8"),
        b"10",
    )
    assert producer.sent[1] == (
        "events",
        json.dumps({"id": 20, "name": "beta"}, sort_keys=True).encode("utf-8"),
        b"20",
    )
