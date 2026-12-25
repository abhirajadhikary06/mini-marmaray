"""Live smoke test for S3Source and S3Sink against local MinIO."""

from __future__ import annotations

import os

from mini_marmaray.common.connectors.s3_connector import (
    S3Config,
    S3Sink,
    S3Source,
    create_s3_client,
)


def main() -> None:
    bucket = os.getenv("MINIO_BUCKET", "mini-marmaray-smoke")
    config = S3Config(
        endpoint_url=os.getenv("S3_ENDPOINT_URL", "http://localhost:9000"),
        region_name=os.getenv("AWS_REGION", "us-east-1"),
        access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "minioadmin"),
        secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin"),
        use_ssl=False,
        force_path_style=True,
    )

    client = create_s3_client(config)
    existing = {b["Name"] for b in client.list_buckets().get("Buckets", [])}
    if bucket not in existing:
        client.create_bucket(Bucket=bucket)

    rows = [{"id": 1, "event": "click"}, {"id": 2, "event": "view"}]
    sink = S3Sink(bucket, "smoke/events.jsonl", file_format="jsonl", client=client)
    sink.write(rows)

    source = S3Source(bucket, "smoke/events.jsonl", file_format="jsonl", client=client)
    read_back = list(source.iter_records())
    assert read_back == rows, f"Mismatch: {read_back}"
    print(f"OK: round-tripped {len(read_back)} records to s3://{bucket}/smoke/events.jsonl")


if __name__ == "__main__":
    main()
