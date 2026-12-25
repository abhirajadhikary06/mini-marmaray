"""Optional S3-compatible (AWS S3 / MinIO) source and sink connectors."""

from __future__ import annotations

import io
import json
import os
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from typing import Any, Literal, Protocol, cast

from mini_marmaray.common.data.avro_payload import AvroPayload
from mini_marmaray.common.sinks.sink import ISink
from mini_marmaray.common.sources.source import ISource

S3Format = Literal["jsonl", "parquet"]


class S3ClientProtocol(Protocol):
    """Minimal boto3-compatible S3 client interface."""

    def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]: ...

    def put_object(self, *, Bucket: str, Key: str, Body: bytes) -> dict[str, Any]: ...


@dataclass(frozen=True)
class S3Config:
    endpoint_url: str | None = None
    region_name: str | None = None
    access_key_id: str | None = None
    secret_access_key: str | None = None
    session_token: str | None = None
    use_ssl: bool = True
    force_path_style: bool = False

    @classmethod
    def from_env(cls) -> S3Config:
        use_ssl_raw = os.getenv("S3_USE_SSL", "true").strip().lower()
        path_style_raw = os.getenv("S3_FORCE_PATH_STYLE", "false").strip().lower()
        return cls(
            endpoint_url=os.getenv("S3_ENDPOINT_URL") or os.getenv("AWS_ENDPOINT_URL"),
            region_name=(
                os.getenv("S3_REGION") or os.getenv("AWS_DEFAULT_REGION") or os.getenv("AWS_REGION")
            ),
            access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
            secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
            session_token=os.getenv("AWS_SESSION_TOKEN"),
            use_ssl=use_ssl_raw not in {"false", "0", "no"},
            force_path_style=path_style_raw in {"true", "1", "yes"},
        )


def create_s3_client(config: S3Config | None = None) -> S3ClientProtocol:
    try:
        import boto3  # type: ignore[import-not-found, import-untyped]
        from botocore.config import Config as BotoConfig  # type: ignore[import-not-found, import-untyped]
    except ImportError as exc:
        raise ImportError(
            "boto3 is required for S3Source/S3Sink; install with `pip install 'mini-marmaray[s3]'`"
        ) from exc

    cfg = config or S3Config.from_env()
    kwargs: dict[str, Any] = {"use_ssl": cfg.use_ssl}
    if cfg.endpoint_url:
        kwargs["endpoint_url"] = cfg.endpoint_url
    if cfg.region_name:
        kwargs["region_name"] = cfg.region_name
    if cfg.access_key_id:
        kwargs["aws_access_key_id"] = cfg.access_key_id
    if cfg.secret_access_key:
        kwargs["aws_secret_access_key"] = cfg.secret_access_key
    if cfg.session_token:
        kwargs["aws_session_token"] = cfg.session_token
    if cfg.force_path_style:
        kwargs["config"] = BotoConfig(s3={"addressing_style": "path"})

    return cast(S3ClientProtocol, boto3.client("s3", **kwargs))


def _import_pyarrow_parquet() -> tuple[Any, Any]:
    """Lazily import pyarrow and pyarrow.parquet."""
    try:
        import pyarrow as pa  # type: ignore[import-not-found, import-untyped]
        import pyarrow.parquet as pq  # type: ignore[import-not-found, import-untyped]
    except ImportError as exc:
        raise ImportError(
            "pyarrow is required for Parquet S3 I/O; install with `pip install 'mini-marmaray[s3]'`"
        ) from exc
    return pa, pq


def _validate_bucket_and_key(bucket: str, key: str) -> None:
    if not bucket.strip():
        raise ValueError("bucket must be non-empty")
    if not key.strip():
        raise ValueError("key must be non-empty")


class S3Source(ISource):
    """Reads JSONL or Parquet records from AWS S3 or MinIO with streaming/chunked APIs."""

    def __init__(
        self,
        bucket: str,
        key: str,
        file_format: S3Format = "jsonl",
        *,
        client: S3ClientProtocol | None = None,
        config: S3Config | None = None,
        batch_size: int = 1000,
    ) -> None:
        _validate_bucket_and_key(bucket, key)
        if batch_size <= 0:
            raise ValueError("batch_size must be positive")
        if file_format not in ("jsonl", "parquet"):
            raise ValueError(f"Unsupported file format: {file_format}")
        self._bucket = bucket
        self._key = key
        self._format: S3Format = file_format
        self._client = client
        self._config = config
        self._batch_size = batch_size

    def _get_client(self) -> S3ClientProtocol:
        if self._client is None:
            self._client = create_s3_client(self._config)
        return self._client

    def iter_records(self) -> Iterator[dict[str, Any]]:
        """Yield records lazily from the S3 object."""
        response = self._get_client().get_object(Bucket=self._bucket, Key=self._key)
        body = response["Body"]

        if self._format == "jsonl":
            for raw_line in body.iter_lines():
                if not raw_line:
                    continue
                line = (
                    raw_line.decode("utf-8").strip()
                    if isinstance(raw_line, bytes)
                    else raw_line.strip()
                )
                if not line:
                    continue
                record = json.loads(line)
                if not isinstance(record, dict):
                    raise ValueError("Expected JSON object per line in JSONL object")
                yield record
        else:
            _, pq = _import_pyarrow_parquet()
            buffer = io.BytesIO(body.read())
            parquet_file = pq.ParquetFile(buffer)
            for batch in parquet_file.iter_batches(batch_size=self._batch_size):
                yield from batch.to_pylist()

    def iter_chunks(self, chunk_size: int | None = None) -> Iterator[list[dict[str, Any]]]:
        """Yield bounded lists of records from the S3 object."""
        size = chunk_size if chunk_size is not None else self._batch_size
        if size <= 0:
            raise ValueError("chunk_size must be positive")

        chunk: list[dict[str, Any]] = []
        for record in self.iter_records():
            chunk.append(record)
            if len(chunk) >= size:
                yield chunk
                chunk = []
        if chunk:
            yield chunk

    def iter_data(self) -> Iterator[AvroPayload]:
        """Yield ``AvroPayload`` objects with S3 source metadata attached."""
        for record in self.iter_records():
            yield AvroPayload(
                data=record,
                metadata={"bucket": self._bucket, "key": self._key, "format": self._format},
            )

    def read(self) -> list[dict[str, Any]]:
        """Read all records from the S3 object into a list."""
        return list(self.iter_records())

    def get_data(self) -> list[AvroPayload]:
        """Read all records as ``AvroPayload`` instances."""
        return list(self.iter_data())


class S3Sink(ISink):
    """Writes JSONL or Parquet records to AWS S3 or MinIO."""

    def __init__(
        self,
        bucket: str,
        key: str,
        file_format: S3Format = "jsonl",
        *,
        client: S3ClientProtocol | None = None,
        config: S3Config | None = None,
    ) -> None:
        _validate_bucket_and_key(bucket, key)
        if file_format not in ("jsonl", "parquet"):
            raise ValueError(f"Unsupported file format: {file_format}")
        self._bucket = bucket
        self._key = key
        self._format: S3Format = file_format
        self._client = client
        self._config = config

    def _get_client(self) -> S3ClientProtocol:
        if self._client is None:
            self._client = create_s3_client(self._config)
        return self._client

    def write(self, data: Iterable[AvroPayload | dict[str, Any]]) -> None:
        """Serialize records from an iterable and upload to the configured S3 key."""
        records = (item.data if isinstance(item, AvroPayload) else item for item in data)

        if self._format == "jsonl":
            buf = io.StringIO()
            for record in records:
                buf.write(json.dumps(record, sort_keys=True) + "\n")
            payload = buf.getvalue().encode("utf-8")
        else:
            pa, pq = _import_pyarrow_parquet()
            rows = list(records)
            if not rows:
                return
            table = pa.Table.from_pylist(rows)
            out = io.BytesIO()
            pq.write_table(table, out)
            payload = out.getvalue()

        self._get_client().put_object(Bucket=self._bucket, Key=self._key, Body=payload)

    def write_chunks(
        self,
        chunks: Iterable[Iterable[AvroPayload | dict[str, Any]]],
        *,
        key_prefix: str | None = None,
    ) -> list[str]:
        """Write each chunk as its own partitioned S3 object (part-00000, part-00001, ...)."""
        prefix = key_prefix or self._key.rsplit(".", 1)[0]
        ext = self._format
        written_keys: list[str] = []
        client = self._get_client()

        for index, chunk in enumerate(chunks):
            part_key = f"{prefix}/part-{index:05d}.{ext}"
            part_sink = S3Sink(
                bucket=self._bucket,
                key=part_key,
                file_format=self._format,
                client=client,
            )
            part_sink.write(chunk)
            written_keys.append(part_key)

        return written_keys
