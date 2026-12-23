"""Unit tests for HudiSource and HudiSink connectors."""

from typing import Any

import pytest

from mini_marmaray.common.connectors import HudiSink, HudiSource, HudiWriteConfig
from mini_marmaray.common.data.avro_payload import AvroPayload


class FakeHudiClient:
    def __init__(self) -> None:
        self.records: list[dict[str, Any]] = []
        self.last_read_args: dict[str, Any] = {}
        self.last_write_options: dict[str, str] = {}

    def read_table(
        self,
        table_path: str,
        query_type: str = "snapshot",
        begin_instant: str | None = None,
    ) -> list[dict[str, Any]]:
        self.last_read_args = {
            "table_path": table_path,
            "query_type": query_type,
            "begin_instant": begin_instant,
        }
        return list(self.records)

    def write_records(
        self,
        table_path: str,
        records: list[dict[str, Any]],
        options: dict[str, str],
    ) -> None:
        self.last_write_options = dict(options)
        self.records.extend(records)


def test_hudi_sink_and_snapshot_source_roundtrip() -> None:
    client = FakeHudiClient()
    config = HudiWriteConfig(
        table_name="events_hudi",
        table_path="/lake/events_hudi",
        record_key_field="id",
        precombine_field="ts",
        partition_path_field="dt",
        operation="upsert",
        table_type="COPY_ON_WRITE",
    )
    batch = [{"id": 1, "ts": 100, "dt": "2026-12-23"}]

    HudiSink(client=client, config=config).write(batch)

    assert client.last_write_options["hoodie.table.name"] == "events_hudi"
    assert client.last_write_options["hoodie.datasource.write.operation"] == "upsert"
    assert client.last_write_options["hoodie.datasource.write.partitionpath.field"] == "dt"

    rows = HudiSource(client=client, table_path="/lake/events_hudi").read()
    assert rows == batch
    assert client.last_read_args["query_type"] == "snapshot"


def test_hudi_connector_supports_avro_payload_contract() -> None:
    client = FakeHudiClient()
    config = HudiWriteConfig(table_name="events_hudi", table_path="/lake/events_hudi")
    payloads = [AvroPayload(data={"id": 1, "name": "alpha"})]

    HudiSink(client=client, config=config).write(iter(payloads))

    assert client.records == [payloads[0].data]
    assert HudiSource(client=client, table_path="/lake/events_hudi").get_data() == payloads


def test_hudi_incremental_source_requires_begin_instant() -> None:
    client = FakeHudiClient()
    with pytest.raises(ValueError, match="begin_instant is required"):
        HudiSource(client=client, table_path="/lake/events_hudi", query_type="incremental")


def test_hudi_sink_skips_empty_batch() -> None:
    client = FakeHudiClient()
    config = HudiWriteConfig(table_name="events_hudi", table_path="/lake/events_hudi")

    HudiSink(client=client, config=config).write([])
    assert client.last_write_options == {}
    assert client.records == []
