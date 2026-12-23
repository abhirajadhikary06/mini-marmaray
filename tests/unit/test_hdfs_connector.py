"""Unit tests for HDFSSource and HDFSSink connectors."""

import pytest

from mini_marmaray.common.connectors import HDFSSink, HDFSSource
from mini_marmaray.common.data.avro_payload import AvroPayload


class FakeHDFSClient:
    def __init__(self) -> None:
        self.files: dict[str, bytes] = {}

    def exists(self, path: str) -> bool:
        return path in self.files

    def read_bytes(self, path: str) -> bytes:
        return self.files[path]

    def write_bytes(self, path: str, data: bytes) -> None:
        self.files[path] = data

    def rename(self, src_path: str, dst_path: str) -> None:
        self.files[dst_path] = self.files.pop(src_path)


def test_hdfs_sink_and_source_roundtrip_with_offset() -> None:
    client = FakeHDFSClient()
    path = "/data/events.jsonl"
    records = [
        {"id": 1, "name": "alpha"},
        {"id": 2, "name": "beta"},
        {"id": 3, "name": "gamma"},
    ]

    HDFSSink(client=client, path=path).write(records)
    assert f"{path}.tmp" not in client.files
    assert client.exists(path)

    all_rows = HDFSSource(client=client, path=path).read()
    assert all_rows == records

    sliced = HDFSSource(client=client, path=path, offset=1, limit=1).read()
    assert sliced == [{"id": 2, "name": "beta"}]


def test_hdfs_connector_supports_avro_payload_contract() -> None:
    client = FakeHDFSClient()
    path = "/data/events.jsonl"
    payloads = [AvroPayload(data={"id": 1, "name": "alpha"})]

    HDFSSink(client=client, path=path).write(iter(payloads))

    assert HDFSSource(client=client, path=path).get_data() == payloads


def test_hdfs_source_missing_path_raises() -> None:
    client = FakeHDFSClient()
    with pytest.raises(FileNotFoundError, match="HDFS path not found"):
        HDFSSource(client=client, path="/missing/events.jsonl").read()


def test_hdfs_source_rejects_non_object_json_line() -> None:
    client = FakeHDFSClient()
    client.write_bytes("/bad.jsonl", b"[1, 2, 3]\n")

    with pytest.raises(ValueError, match="Expected JSON object line"):
        HDFSSource(client=client, path="/bad.jsonl").read()
