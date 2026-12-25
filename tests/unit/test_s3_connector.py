"""Unit tests for optional S3-compatible (AWS S3 / MinIO) connectors."""

from __future__ import annotations

import io
import json
from typing import Any

import pytest

from mini_marmaray.common.connectors.s3_connector import S3Config, S3Sink, S3Source
from mini_marmaray.common.data.avro_payload import AvroPayload


class FakeStreamingBody:
    def __init__(self, data: bytes) -> None:
        self._data = data

    def read(self) -> bytes:
        return self._data

    def iter_lines(self):
        return iter(self._data.splitlines())


class FakeS3Client:
    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}

    def put_object(self, *, Bucket: str, Key: str, Body: bytes) -> dict[str, Any]:
        self.objects[(Bucket, Key)] = Body
        return {"ETag": "fake"}

    def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
        if (Bucket, Key) not in self.objects:
            raise KeyError(f"Object not found: s3://{Bucket}/{Key}")
        return {"Body": FakeStreamingBody(self.objects[(Bucket, Key)])}


def test_s3_jsonl_roundtrip_and_streaming() -> None:
    client = FakeS3Client()
    sink = S3Sink("lake", "events/data.jsonl", file_format="jsonl", client=client)
    sink.write([AvroPayload(data={"id": 1, "event": "click"}), {"id": 2, "event": "view"}])

    source = S3Source("lake", "events/data.jsonl", file_format="jsonl", client=client)
    chunks = list(source.iter_chunks(chunk_size=1))
    assert chunks == [[{"id": 1, "event": "click"}], [{"id": 2, "event": "view"}]]

    payloads = list(source.iter_data())
    assert payloads[0].metadata == {"bucket": "lake", "key": "events/data.jsonl", "format": "jsonl"}


def test_s3_write_chunks_creates_partitioned_keys() -> None:
    client = FakeS3Client()
    sink = S3Sink("lake", "events/data.jsonl", file_format="jsonl", client=client)

    keys = sink.write_chunks([[{"id": 1}], [{"id": 2}, {"id": 3}]], key_prefix="events/batch")
    assert keys == ["events/batch/part-00000.jsonl", "events/batch/part-00001.jsonl"]
    assert len(client.objects) == 2


def test_s3_parquet_roundtrip() -> None:
    pytest.importorskip("pyarrow")
    client = FakeS3Client()
    sink = S3Sink("lake", "events/data.parquet", file_format="parquet", client=client)
    sink.write([{"id": 1, "name": "alpha"}, {"id": 2, "name": "beta"}])

    source = S3Source("lake", "events/data.parquet", file_format="parquet", client=client, batch_size=1)
    assert list(source.iter_records()) == [
        {"id": 1, "name": "alpha"},
        {"id": 2, "name": "beta"},
    ]


def test_s3_config_from_env_for_minio(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("S3_ENDPOINT_URL", "http://localhost:9000")
    monkeypatch.setenv("AWS_REGION", "us-east-1")
    monkeypatch.setenv("S3_USE_SSL", "false")

    cfg = S3Config.from_env()
    assert cfg.endpoint_url == "http://localhost:9000"
    assert cfg.region_name == "us-east-1"
    assert cfg.use_ssl is False


def test_s3_validation_errors() -> None:
    client = FakeS3Client()
    with pytest.raises(ValueError, match="bucket must be non-empty"):
        S3Source("", "key.jsonl", client=client)
    with pytest.raises(ValueError, match="batch_size must be positive"):
        S3Source("bucket", "key.jsonl", client=client, batch_size=0)