<p align="center">
  <img src="https://raw.githubusercontent.com/abhirajadhikary06/mini-marmaray/main/assets/marmaray-long.png" alt="mini-marmaray logo">
</p>

<h1 align="center">mini-marmaray</h1>

<p align="center">
  A Python data ingestion and dispersal framework inspired by Uber's Marmaray.<br>
  Single-process pipelines for simple jobs, and a separate PySpark data plane for distributed ones.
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
</p>

<p align="center">
  <a href="#quick-start">Quick start</a> ·
  <a href="#how-it-works">How it works</a> ·
  <a href="#connectors">Connectors</a> ·
  <a href="#yaml-configuration-and-cli">YAML CLI</a> ·
  <a href="#python-sdk">Python SDK</a> ·
  <a href="#local-web-ui">Local UI</a> ·
  <a href="#distributed-data-plane">Distributed</a> ·
  <a href="#docker">Docker</a> ·
  <a href="#development">Development</a>
</p>

Read the [Building mini-marmaray project journal](https://careful-consonant-635.notion.site/Building-mini-marmaray-43e6635a6bee8058aed7ea24cb9bff3b) for the story behind the project.

## Features

- **Source-to-sink pipelines** with validation, transformation and error quarantine.
- **Reliability tools:** retry policies, failure handling, idempotency helpers, checkpoints, and a prepare/commit/abort sink interface.
- **Many connectors:** files, PostgreSQL, DuckDB, S3/MinIO, HTTP, Kafka, Cassandra, HDFS, Hive and Hudi.
- **Spark data plane:** columnar and lakehouse I/O, Kafka streaming, bulk loads, dead-letter routing, partition checkpoints and metrics export.
- **YAML pipelines and CLI:** define, validate, and run distributed jobs from configuration files.
- **Optional local UI:** inspect YAML configs and checkpoint state through a small local web app.

## Quick start

You need Python 3.12 or newer and [uv](https://docs.astral.sh/uv/).

```bash
git clone https://github.com/abhirajadhikary06/mini-marmaray.git
cd mini-marmaray
uv sync --dev
uv run python examples/phase_1_7_pipeline_example.py
```

Expected output:

```text
Run example-001: read=3, valid=2, errors=1, checkpoint=3
```

The example reads three JSONL records, quarantines the one with a negative amount, adds a `currency` field to the other two, and saves a checkpoint.

The core of it looks like this:

```python
from mini_marmaray.common.connectors.file_connector import FileSink, FileSource
from mini_marmaray.common.data.avro_payload import AvroPayload
from mini_marmaray.common.job.pipeline_runner import PipelineRunner
from mini_marmaray.common.metadata import CheckpointManager, FileMetadataManager
from mini_marmaray.common.reliability import FailureHandler, RetryPolicy

metadata = FileMetadataManager("meta.json")

runner = PipelineRunner(
    source=FileSource("events.jsonl", file_format="jsonl"),
    sink=FileSink("valid.jsonl", file_format="jsonl"),
    error_sink=FileSink("quarantine.jsonl", file_format="jsonl"),
    checkpoint_manager=CheckpointManager(metadata),
    failure_handler=FailureHandler(metadata),
    is_valid=lambda p: p.data.get("amount", 0) > 0,
    transform=lambda p: AvroPayload(data={**p.data, "currency": "INR"}),
    retry_policy=RetryPolicy(max_attempts=2, initial_delay_seconds=0.0),
)

result = runner.run(run_id="example-001")
```

There is also a DuckDB example:

```bash
uv run --extra duckdb python examples/duckdb_pipeline_example.py
```

## YAML configuration and CLI

The `marmaray` command validates YAML pipeline files, runs configured Spark jobs, and inspects checkpoint state. Start with the [example pipeline](https://github.com/abhirajadhikary06/mini-marmaray/blob/main/examples/pipeline.yml).

Validate a config without starting Spark:

```bash
uv run marmaray validate examples/pipeline.yml
```

To run a job, edit `source.path` in the YAML file to point to data available to Spark, then run:

```bash
uv run marmaray run examples/pipeline.yml
```

Use `--dry-run` to read and transform the data without writing to the sink or advancing the checkpoint. Spark still starts and reads the configured input:

```bash
uv run marmaray run examples/pipeline.yml --dry-run
```

The run command still needs a working Spark runtime and a readable input path. Lakehouse writes also require the matching Spark connector and catalog configuration.

Inspect a job's checkpoint:

```bash
uv run marmaray status \
  --job-id orders_etl_v1 \
  --checkpoint-dir .marmaray/checkpoints
```

## Local Web UI

From a source checkout, install the optional UI dependencies and start the server:

```bash
uv sync --extra ui
uv run marmaray ui
```

To use the CLI from a PyPI installation, install the UI extra as a `uv` tool:

```bash
uv tool install "mini-marmaray[ui]"
marmaray ui
```

The CLI defaults to `127.0.0.1:8080`, reads pipeline YAML files from `examples`, and reads checkpoints from `.marmaray/checkpoints`. Override these settings as needed:

```bash
marmaray ui \
  --host 127.0.0.1 \
  --port 8080 \
  --config-dir ./configs \
  --checkpoint-dir ./.marmaray/checkpoints
```

Open [http://127.0.0.1:8080](http://127.0.0.1:8080) to use the Studio UI. It includes an interactive SVG DAG lineage view with an inspector drawer, a per-partition checkpoint table with CAS version and lag badges, a dry-run trigger, and Area/Line/Bar Prometheus metric charts.

The frontend is separated from the API backend: [index.html](./mini_marmaray/ui/templates/index.html) defines the page, [app.css](./mini_marmaray/ui/static/app.css) contains its styles, and [app.js](./mini_marmaray/ui/static/app.js) handles interactions. FastAPI routes remain in [app.py](./mini_marmaray/ui/app.py).

The UI also exposes these JSON endpoints:

- `GET /api/configs` lists configs in the configured directory.
- `GET /api/validate?path=pipeline.yml` validates a config relative to that directory.
- `GET /api/dag?path=pipeline.yml` returns the pipeline DAG and raw YAML.
- `GET /api/checkpoints?job_id=orders_etl_v1` reads checkpoint state.
- `GET /api/checkpoints/all` lists all discovered checkpoint states.
- `GET /api/metrics` returns raw Prometheus snapshots and parsed metric series.
- `POST /api/dry-run` validates a pipeline without writing to its sink or checkpoint. Send JSON such as `{"path":"pipeline.yml","check_source":true}`.

The server binds to `127.0.0.1` by default and has no authentication; keep it local unless you add appropriate access controls.

## How it works

<p align="center">
  <img src="https://raw.githubusercontent.com/abhirajadhikary06/mini-marmaray/main/assets/mini-marmaray-architecture(single-processor).png" alt="Sources flow through planning, processing, valid and error sinks, with retry and checkpoint handling" width="100%">
</p>

`PipelineRunner` runs these stages in order:

| Stage | What happens |
| --- | --- |
| Plan | Computes work units, if a calculator is configured |
| Read | Reads all records from the source, with retries |
| Fork and process | Splits valid from invalid records and transforms the valid ones |
| Write and commit | Writes errors to the error sink, then valid records to the main sink, with retries |
| Checkpoint | Saves the offset after the writes succeed |

### Behaviour to know before production use

- The runner loads each run's records into memory.
- The saved offset is `next_offset` if you pass it to `run()`, otherwise the number of records read. The runner does not pass it back to the source, so resuming from a position is up to your source or application.
- Error records are written before the main write and are not covered by its retry or abort. A failed and repeated run can quarantine the same records again.
- Atomicity depends on the sink. Do not assume exactly-once delivery.

## Connectors

| Connector | Extra | Notes |
| --- | --- | --- |
| Local file | none | Built in |
| PostgreSQL | `postgres` | Source and sink (Psycopg) |
| DuckDB | `duckdb` | Source and sink |
| S3 / MinIO | `s3` | Source and sink (Boto3); configure credentials |
| HTTP/REST | `http` | Source only (HTTPX) |
| Kafka | `kafka` | Consumer and producer adapters; auto-commit is off by default, so commit after downstream success |
| Cassandra | `cassandra` | Configure contact points and credentials |
| HDFS | `hdfs` | WebHDFS/HttpFS; Kerberos users can wrap an `hdfs` Kerberos client |
| Hive | `hive` | HiveServer2 via PyHive (see note below) |
| Hudi | none | Needs a compatible Hudi Spark bundle on Spark's classpath; reads are materialized in memory |

Install only what you need:

```bash
uv sync --extra kafka --extra postgres   # selected extras
uv sync --extra prometheus --extra otel  # runtime metrics exporters
uv sync --extra all                      # every pip-installable adapter
```

Or with pip, inside a virtual environment:

```bash
python -m pip install -e ".[kafka,postgres]"
python -m pip install -e ".[prometheus,otel]"  # runtime metrics exporters
```

Service connectors are written against client protocols, so you can test them with fakes or pass in your own client (for custom TLS, Kerberos or cloud authentication).

> **Note:** PyHive's upstream project labels itself unsupported. Review this before using it in production, or implement `HiveClientProtocol` with another HiveServer2 client.

## Distributed data plane

`mini_marmaray.common.distributed` works on Spark DataFrames and is separate from `PipelineRunner`.

### Architecture

![mini-marmaray distributed architecture](https://raw.githubusercontent.com/abhirajadhikary06/mini-marmaray/main/assets/mini-marmaray-distributed-architecture.png)

| Area | Module |
| --- | --- |
| Source, transform and sink contracts | `contract` |
| Parquet/Avro files and HDFS | `storage` |
| Delta, Iceberg and Hudi tables | `lakehouse` |
| Structured Streaming with Kafka | `kafka_streaming` |
| Hive and Cassandra bulk writes | `bulk_loaders` |
| DataFrame transforms | `transforms` |
| Dead-letter routing | `dlq` |
| Checkpoints and versioned state | `state` |
| Prometheus and OpenTelemetry formatters and runtime exporters | `observability` |
| Spark tuning and key salting | `tuning` |

You need Java 17 and a working Spark runtime. Connector JARs, catalogs and external services are not bundled or started for you.

### Spark scale benchmark

First verify the Spark connection and HDFS output path with a small run:

```bash
export SPARK_MASTER_URL="spark://your-master-host:7077"

uv run spark-submit \
  --master "$SPARK_MASTER_URL" \
  --deploy-mode client \
  benchmarks/distributed_scale_spark.py \
  --tier smoke \
  --rows 250000 \
  --partitions 8 \
  --master "$SPARK_MASTER_URL" \
  --work-dir hdfs:///benchmarks/mini-marmaray/phase8 \
  --output-dir artifacts/benchmarks
```

After the smoke run succeeds, measure 10 GiB, 100 GiB, and 1 TiB synthetic payload writes sequentially on the Spark cluster:

```bash
uv run spark-submit \
  --master "$SPARK_MASTER_URL" \
  --deploy-mode client \
  --conf spark.executor.instances=4 \
  --conf spark.executor.cores=4 \
  --conf spark.executor.memory=8g \
  benchmarks/distributed_scale_spark.py \
  --tiers 10gb 100gb 1tb \
  --master "$SPARK_MASTER_URL" \
  --row-bytes 1024 \
  --partitions 1000 \
  --work-dir hdfs:///benchmarks/mini-marmaray/phase8 \
  --output-dir artifacts/benchmarks
```

Replace the Spark master URL and executor sizing with values for your cluster. The run writes each tier under its own HDFS directory and updates the combined `phase8_spark_benchmark.md` and `.json` reports after each successful tier. The benchmark generates synthetic data; logical payload throughput is reported separately from compressed Parquet output throughput. Driver RSS is not cluster-wide memory usage. The 1 TiB tier writes a large workload and requires sufficient cluster capacity and HDFS space.

### Python SDK

The fluent SDK accepts a PySpark DataFrame, applies transforms, counts valid and quarantined rows, and can save checkpoints. For example, with `df` as a Spark DataFrame:

```python
from mini_marmaray.sdk import DistributedPipeline

result = (
    DistributedPipeline("orders")
    .rename({"raw_name": "customer_name"})
    .select(["order_id", "customer_name", "amount"])
    .with_dlq("amount > 0", error_reason="non_positive_amount")
    .with_checkpoints(".marmaray/checkpoints")
    .run_dataframe(df, partition="orders:0", offset=100)
)

print(result.status, result.rows_valid, result.rows_quarantined)
```

Add `.with_lakehouse_sink(...)` to write valid rows. The SDK reports the quarantined row count but does not persist those rows itself. The returned result also includes run duration, checkpoint state, Prometheus metrics, and any error.

### Distributed Pipeline Example

Run the end-to-end example (input, transforms, DLQ routing, lakehouse sink config, CAS checkpoints, and metrics):

```bash
uv run python examples/distributed_pipeline_example.py --work-dir /tmp/marmaray-example
```

## Docker

Build the image and run its default Spark example locally:

```bash
docker build -t mini-marmaray:local .
docker run --rm mini-marmaray:local
```

The image includes Java 17 and the project runtime dependencies. Spark connector JARs and external services are still your responsibility.

## Local service tests

These smoke tests need Docker.

MinIO:

```bash
docker compose -f docker-compose.minio.yml up -d --wait
uv run --extra s3 python scripts/smoke_minio.py
docker compose -f docker-compose.minio.yml down
```

PostgreSQL:

```bash
docker compose -f docker-compose.postgres.yml up -d --wait
uv run --extra postgres python scripts/smoke_postgres.py
docker compose -f docker-compose.postgres.yml down
```

## Development

CI runs these checks on Python 3.12 and 3.13 with Java 17:

```bash
uv run ruff check .
uv run ruff format --check .
uv run mypy mini_marmaray
uv run pytest
```

Spark tests run in local mode. See [DEVELOPMENT_PLAN.md](DEVELOPMENT_PLAN.md) for the project plan.

## License

Released under the [Apache 2.0 License](LICENSE).

This is an independent project inspired by Marmaray and is not affiliated with Uber.