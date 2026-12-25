<p align="center">
  <img src="assets/marmaray-long.png" alt="mini-marmaray logo">
</p>

# mini-marmaray

A Python data ingestion and processing framework inspired by Uber Marmaray. It provides
single-process pipeline building blocks and a separate PySpark-based distributed data plane.

## Requirements

- Python 3.12 or newer (as declared in `pyproject.toml`).
- Java and a working Spark runtime are needed for PySpark features and Spark integration tests.

## Install

With [uv](https://docs.astral.sh/uv/):

```bash
uv sync --dev
```

Or install the package and its runtime dependencies into an active virtual environment:

```bash
python -m pip install -e .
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
dependencies. Except for local files, the package does not currently bundle concrete client
adapters for these services.

| Connector | What is included | What you need to provide |
| --- | --- | --- |
| Local file | JSONL and CSV source and sink using the local filesystem | Nothing beyond the package |
| Kafka (single-process) | Source and sink logic using `KafkaConsumerProtocol` and `KafkaProducerProtocol` | A Kafka client adapter that implements those protocols |
| HDFS | JSONL source and sink logic using `HDFSClientProtocol` | An HDFS client adapter |
| Hive | Query and insert logic using `HiveClientProtocol` | A Hive client adapter |
| Hudi (single-process) | Read/write logic and Hudi option configuration using `HudiClientProtocol` | A Hudi client adapter |
| Cassandra (single-process) | CQL source and sink logic using `CassandraClientProtocol` | A Cassandra client adapter |

The separate distributed package uses Spark DataFrame APIs for Parquet/Avro files, HDFS,
Structured Streaming Kafka, Hive and Cassandra bulk writes, and Delta/Iceberg/Hudi tables.
These integrations require a compatible Spark runtime and the corresponding connector packages,
catalogs, and service configuration; those external services and Spark extensions are not bundled
or started by mini-marmaray.

## Supported Python Versions

* Python **3.12+** (uses PEP 695 generic type syntax such as `class ForkError[T]`, `def run_once[T]`, and `enum.StrEnum`).
* Tested with PySpark in `local[*]` / `local[1]` modes.

## Installation

Clone the repository and install dependencies in a virtual environment (using `uv` or `pip`):

```bash
git clone [https://github.com/abhirajadhikary06/mini-marmaray.git](https://github.com/abhirajadhikary06/mini-marmaray.git)
cd mini-marmaray

# Using uv
uv venv
uv pip install -e ".[dev]"

# Or using pip
python -m venv .venv
source .venv/bin/activate   # Windows PowerShell: .venv\Scripts\Activate.ps1
pip install -e ".[dev]"