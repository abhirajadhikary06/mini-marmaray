"""Unit tests for optional production service-client adapters."""

from __future__ import annotations

import io
import sys
from collections import namedtuple
from collections.abc import Iterator
from contextlib import contextmanager
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest

from mini_marmaray.common.connectors import (
    CassandraDriverAdapter,
    HDFSSink,
    HDFSSource,
    HiveSink,
    HiveSource,
    KafkaPythonConsumerAdapter,
    KafkaPythonProducerAdapter,
    KafkaSink,
    PyHiveClientAdapter,
    SparkHudiClientAdapter,
    WebHDFSAdapter,
    create_kafka_consumer,
)
from mini_marmaray.common.connectors.hudi_connector import HudiSink, HudiSource, HudiWriteConfig


class FakeKafkaConsumer:
    def __init__(self) -> None:
        self.poll_args: dict[str, int] = {}
        self.committed = False

    def poll(self, *, timeout_ms: int, max_records: int) -> dict[str, list[Any]]:
        self.poll_args = {"timeout_ms": timeout_ms, "max_records": max_records}
        return {
            "partition-0": [
                SimpleNamespace(
                    value=f'{{"id": {index}}}'.encode(),
                    offset=index + 3,
                    topic="events",
                    partition=0,
                )
                for index in range(1, max_records + 1)
            ]
        }

    def commit(self) -> None:
        self.committed = True


class FakeDeliveryFuture:
    def __init__(self) -> None:
        self.waited = False

    def get(self) -> None:
        self.waited = True


class FakeKafkaProducer:
    def __init__(self) -> None:
        self.sent: list[tuple[str, bytes, bytes | None]] = []
        self.futures: list[FakeDeliveryFuture] = []
        self.flushed = False

    def send(self, topic: str, *, value: bytes, key: bytes | None) -> FakeDeliveryFuture:
        self.sent.append((topic, value, key))
        future = FakeDeliveryFuture()
        self.futures.append(future)
        return future

    def flush(self) -> None:
        self.flushed = True


def test_kafka_python_adapters_poll_records_and_wait_for_delivery() -> None:
    consumer = FakeKafkaConsumer()
    source_adapter = KafkaPythonConsumerAdapter(consumer, poll_timeout_ms=250)
    assert [message.offset for message in source_adapter.poll_messages(1)] == [4]
    assert consumer.poll_args == {"timeout_ms": 250, "max_records": 1}
    source_adapter.commit()
    assert consumer.committed is True

    producer = FakeKafkaProducer()
    sink_adapter = KafkaPythonProducerAdapter(producer)
    KafkaSink(sink_adapter, topic="events").write([{"id": 1}])
    assert producer.flushed is True
    assert all(future.waited for future in producer.futures)


def test_kafka_consumer_factory_disables_auto_commit_by_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    constructor_args: dict[str, Any] = {}

    class FakeKafkaConsumerFactory:
        def __init__(self, *topics: str, **options: Any) -> None:
            constructor_args["topics"] = topics
            constructor_args["options"] = options

    kafka_module = ModuleType("kafka")
    kafka_module.KafkaConsumer = FakeKafkaConsumerFactory
    monkeypatch.setitem(sys.modules, "kafka", kafka_module)

    create_kafka_consumer(
        "events",
        bootstrap_servers="localhost:9092",
        group_id="mini-marmaray",
    )

    assert constructor_args["topics"] == ("events",)
    assert constructor_args["options"]["enable_auto_commit"] is False


class FakeCassandraSession:
    def __init__(self) -> None:
        self.closed = False

    def execute(self, query: str, parameters: Any) -> list[Any]:
        row_type = namedtuple("Row", "id name")
        return [row_type(1, "one")]

    def shutdown(self) -> None:
        self.closed = True


class FakeCassandraCluster:
    def __init__(self) -> None:
        self.closed = False

    def shutdown(self) -> None:
        self.closed = True


def test_cassandra_driver_adapter_converts_rows_and_closes_resources() -> None:
    session = FakeCassandraSession()
    cluster = FakeCassandraCluster()
    adapter = CassandraDriverAdapter(session, cluster=cluster)

    assert adapter.execute("SELECT id, name FROM events") == [{"id": 1, "name": "one"}]
    adapter.close()
    assert session.closed is True
    assert cluster.closed is True


class FakeWebHDFSClient:
    def __init__(self) -> None:
        self.files: dict[str, bytes] = {}

    def status(self, path: str, *, strict: bool) -> dict[str, str] | None:
        return {"type": "FILE"} if path in self.files else None

    @contextmanager
    def read(self, path: str, *, encoding: None) -> Iterator[io.BytesIO]:
        yield io.BytesIO(self.files[path])

    @contextmanager
    def write(
        self,
        path: str,
        *,
        overwrite: bool,
        encoding: None,
    ) -> Iterator[io.BytesIO]:
        writer = io.BytesIO()
        yield writer
        self.files[path] = writer.getvalue()

    def rename(self, src_path: str, dst_path: str) -> bool:
        self.files[dst_path] = self.files.pop(src_path)
        return True


def test_webhdfs_adapter_supports_existing_hdfs_source_and_sink() -> None:
    adapter = WebHDFSAdapter(FakeWebHDFSClient())
    HDFSSink(adapter, "/events.jsonl").write([{"id": 1}, {"id": 2}])

    assert adapter.exists("/events.jsonl") is True
    assert HDFSSource(adapter, "/events.jsonl").read() == [{"id": 1}, {"id": 2}]


class FakeHiveCursor:
    description = [("id",), ("name",)]

    def __init__(self, connection: FakeHiveConnection) -> None:
        self._connection = connection

    def execute(self, statement: str) -> None:
        self._connection.statements.append(statement)

    def fetchall(self) -> list[tuple[int, str]]:
        return [(1, "one")]

    def close(self) -> None:
        self._connection.closed_cursors += 1


class FakeHiveConnection:
    def __init__(self) -> None:
        self.statements: list[str] = []
        self.closed_cursors = 0

    def cursor(self) -> FakeHiveCursor:
        return FakeHiveCursor(self)

    def close(self) -> None:
        pass


def test_pyhive_adapter_maps_query_rows_and_executes_sink_statements() -> None:
    connection = FakeHiveConnection()
    adapter = PyHiveClientAdapter(connection)

    assert HiveSource(adapter, table="events").read() == [{"id": 1, "name": "one"}]
    HiveSink(adapter, table="events").write([{"id": 2, "name": "two"}])
    assert connection.statements == [
        "SELECT * FROM default.events",
        "INSERT INTO TABLE default.events (id, name) VALUES (2, 'two')",
    ]
    assert connection.closed_cursors == 2


class FakeSparkRow:
    def asDict(self, *, recursive: bool) -> dict[str, Any]:
        return {"id": 1, "nested": {"name": "one"}}


class FakeSparkDataFrame:
    def __init__(self, state: dict[str, Any], rows: list[dict[str, Any]] | None = None) -> None:
        self._state = state
        self._rows = rows or []

    def collect(self) -> list[FakeSparkRow]:
        return [FakeSparkRow()]

    @property
    def write(self) -> FakeSparkWriter:
        return FakeSparkWriter(self._state, self._rows)


class FakeSparkReader:
    def __init__(self, state: dict[str, Any]) -> None:
        self._state = state

    def format(self, source_format: str) -> FakeSparkReader:
        self._state["read_format"] = source_format
        return self

    def option(self, name: str, value: str) -> FakeSparkReader:
        self._state.setdefault("read_options", {})[name] = value
        return self

    def load(self, path: str) -> FakeSparkDataFrame:
        self._state["read_path"] = path
        return FakeSparkDataFrame(self._state)


class FakeSparkWriter:
    def __init__(self, state: dict[str, Any], rows: list[dict[str, Any]]) -> None:
        self._state = state
        self._rows = rows

    def format(self, target_format: str) -> FakeSparkWriter:
        self._state["write_format"] = target_format
        return self

    def options(self, **options: str) -> FakeSparkWriter:
        self._state["write_options"] = options
        return self

    def mode(self, mode: str) -> FakeSparkWriter:
        self._state["write_mode"] = mode
        return self

    def save(self, path: str) -> None:
        self._state["write_path"] = path
        self._state["written_rows"] = self._rows


class FakeSpark:
    def __init__(self) -> None:
        self.state: dict[str, Any] = {}
        self.read = FakeSparkReader(self.state)

    def createDataFrame(self, rows: list[dict[str, Any]]) -> FakeSparkDataFrame:
        return FakeSparkDataFrame(self.state, rows)


def test_spark_hudi_adapter_reads_and_writes_using_hudi_options() -> None:
    spark = FakeSpark()
    adapter = SparkHudiClientAdapter(spark)
    config = HudiWriteConfig(table_name="events", table_path="/lake/events")
    HudiSink(adapter, config).write([{"id": 1}])

    assert spark.state["write_format"] == "hudi"
    assert spark.state["write_mode"] == "append"
    assert spark.state["write_path"] == "/lake/events"
    assert spark.state["written_rows"] == [{"id": 1}]

    rows = HudiSource(
        adapter,
        "/lake/events",
        query_type="incremental",
        begin_instant="20261225123456",
    ).read()
    assert rows == [{"id": 1, "nested": {"name": "one"}}]
    assert spark.state["read_options"] == {
        "hoodie.datasource.query.type": "incremental",
        "hoodie.datasource.read.begin.instanttime": "20261225123456",
    }
