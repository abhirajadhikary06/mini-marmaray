<p align="center">
  <img src="assets/marmaray-long.png" alt="mini-marmaray logo">
</p>

# mini-marmaray

A Python data ingestion and processing framework inspired by Uber Marmaray. It provides
single-process pipeline building blocks and a separate PySpark-based distributed data plane.

## Requirements

- Python **3.12 or newer**, as declared in `pyproject.toml`. The code uses Python 3.12 syntax.
- Java and a working Spark runtime are needed for PySpark features and Spark integration tests.

## Installation

Clone the repository and install its dependencies with [uv](https://docs.astral.sh/uv/):

```bash
git clone https://github.com/abhirajadhikary06/mini-marmaray.git
cd mini-marmaray
uv sync --dev
```

Alternatively, install the package and its runtime dependencies into an active virtual
environment:

```bash
python -m venv .venv
source .venv/bin/activate  # Windows PowerShell: .venv\Scripts\Activate.ps1
python -m pip install -e .
```

For AWS S3 or MinIO support, install the optional dependencies:

```bash
uv sync --extra s3
# or, in an active virtual environment:
python -m pip install -e ".[s3]"
```

To run the S3 round-trip smoke test against local MinIO:

```bash
docker compose -f docker-compose.minio.yml up -d --wait
uv run --extra s3 python scripts/smoke_minio.py
docker compose -f docker-compose.minio.yml down
```

## Run the example

The [Phase 1–7 pipeline example](examples/phase_1_7_pipeline_example.py) reads JSONL records
from a local file, routes invalid records to a quarantine file, writes valid records to another
file, and saves a checkpoint.

```bash
uv run python examples/phase_1_7_pipeline_example.py
```

Expected output:

```text
Run example-001: read=3, valid=2, errors=1, checkpoint=3
```

## Connector support

The in-process connectors use small client protocols so they can be tested without service
dependencies. S3/MinIO has an optional `boto3` adapter; the other listed service connectors need
you to provide an adapter implementing their protocol.

| Connector | What is included | What you need to provide |
| --- | --- | --- |
| Local file | JSONL and CSV source and sink using the local filesystem | Nothing beyond the package |
| Kafka (single-process) | Source and sink logic using `KafkaConsumerProtocol` and `KafkaProducerProtocol` | A Kafka client adapter that implements those protocols |
| HDFS | JSONL source and sink logic using `HDFSClientProtocol` | An HDFS client adapter |
| Hive | Query and insert logic using `HiveClientProtocol` | A Hive client adapter |
| Hudi (single-process) | Read/write logic and Hudi option configuration using `HudiClientProtocol` | A Hudi client adapter |
| Cassandra (single-process) | CQL source and sink logic using `CassandraClientProtocol` | A Cassandra client adapter |
| S3 / MinIO | JSONL and Parquet source and sink using the optional `boto3` and `pyarrow` dependencies | AWS S3 credentials or an S3-compatible service |

The separate distributed package uses Spark DataFrame APIs for Parquet/Avro files, HDFS,
Structured Streaming Kafka, Hive and Cassandra bulk writes, and Delta/Iceberg/Hudi tables.
These integrations require a compatible Spark runtime and the corresponding connector packages,
catalogs, and service configuration; those external services and Spark extensions are not bundled
or started by mini-marmaray.

## Tested Spark Mode

The Spark tests use local modes such as `local[*]` and `local[1]`. A Python version support
matrix is not configured in CI yet.
