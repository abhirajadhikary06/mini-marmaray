<p align="center">
  <img src="assets/marmaray-long.png" alt="mini-marmaray logo">
</p>

<h1 align="center">mini-marmaray</h1>

<p align="center">
  A Python data ingestion and processing framework inspired by Uber Marmaray, with
  single-process pipelines and a separate PySpark data plane.
</p>

<p align="center">
  <a href="https://github.com/abhirajadhikary06/mini-marmaray/actions/workflows/ci.yml">
    <img src="https://github.com/abhirajadhikary06/mini-marmaray/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI status">
  </a>
  <a href="https://www.python.org/">
    <img src="https://img.shields.io/badge/python-3.12%20%7C%203.13-blue" alt="Python 3.12 and 3.13">
  </a>
  <a href="LICENSE">
    <img src="https://img.shields.io/github/license/abhirajadhikary06/mini-marmaray" alt="Apache 2.0 license">
  </a>
  <a href="https://github.com/abhirajadhikary06/mini-marmaray">
    <img src="https://img.shields.io/github/stars/abhirajadhikary06/mini-marmaray?style=flat" alt="GitHub stars">
  </a>
</p>

## Architecture

<p align="center">
  <img
    src="assets/mini-marmaray-architecture(single-processor).png"
    alt="mini-marmaray single-processor architecture: sources flow through planning, processing, valid and error sinks, with retry and checkpoint handling"
    width="100%"
  >
</p>

## Requirements

- Minimum Python version: **3.12**, as declared in `pyproject.toml`.
- CI-tested Python versions: **3.12 and 3.13**. Newer versions are not yet in the CI matrix.
- Java 17 and a working Spark runtime are needed for PySpark features and Spark integration tests.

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

## Run a source-to-sink example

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

Service connector source/sink logic is built against client protocols, so it can be tested with
fakes or used with a custom client. The adapters below implement those protocols using optional
client libraries or an application-configured runtime:

| Connector | Production adapter | Install/runtime requirement |
| --- | --- | --- |
| Local file | Built in | None |
| Kafka (single-process) | `KafkaPythonConsumerAdapter` / `create_kafka_consumer()` and `KafkaPythonProducerAdapter` / `create_kafka_producer()` | `mini-marmaray[kafka]`; configure broker and security options; consumer auto-commit is off by default, so commit after downstream success |
| Cassandra (single-process) | `CassandraDriverAdapter` / `create_cassandra_client()` | `mini-marmaray[cassandra]`; configure contact points and credentials |
| HDFS | `WebHDFSAdapter` / `create_webhdfs_client()` for WebHDFS/HttpFS | `mini-marmaray[hdfs]`; Kerberos users can wrap an `hdfs` Kerberos client |
| Hive | `PyHiveClientAdapter` / `create_pyhive_client()` for HiveServer2 | `mini-marmaray[hive]`; pass PyHive authentication options |
| Hudi (single-process) | `SparkHudiClientAdapter` using a configured `SparkSession` | PySpark is installed with the package; a compatible Hudi Spark bundle must be on Spark's classpath; reads materialize results in memory |
| S3 / MinIO | Boto3-backed source and sink | `mini-marmaray[s3]`; configure AWS credentials or an S3-compatible service |
| PostgreSQL | Psycopg-backed source and sink | `mini-marmaray[postgres]` |
| DuckDB | DuckDB-backed source and sink | `mini-marmaray[duckdb]` |
| HTTP/REST | HTTPX-backed source | `mini-marmaray[http]` |

Install any combination of Python service clients with `uv sync --extra <name>` (or
`python -m pip install -e ".[<name>]"`). For example:

```bash
uv sync --extra kafka --extra cassandra --extra hdfs --extra hive
```

`uv sync --extra all` installs all pip-installable adapters. Hudi's Spark bundle is not a Python
package; add a bundle compatible with the Spark/Hudi versions to the Spark runtime separately.
Adapters can also wrap clients configured by the application, which is useful for custom TLS,
Kerberos, or cloud authentication.

The optional Hive adapter uses PyHive, whose upstream project currently labels itself unsupported.
Review that dependency's maintenance status before adopting it in production; applications can use
another HiveServer2 DB-API client by implementing `HiveClientProtocol`.

The separate distributed package uses Spark DataFrame APIs for Parquet/Avro files, HDFS,
Structured Streaming Kafka, Hive and Cassandra bulk writes, and Delta/Iceberg/Hudi tables.
These integrations require a compatible Spark runtime and the corresponding connector packages,
catalogs, and service configuration; those external services and Spark extensions are not bundled
or started by mini-marmaray.

## Tested Spark Mode

The Spark tests use local modes such as `local[*]` and `local[1]`. A Python version support
matrix is not configured in CI yet.
