## Phase 1 — Foundation
- [x] Inspect the original Marmaray repository
- [x] Understand the original package structure
- [x] Study AvroPayload
- [x] Implement AvroPayload in Python (`mini_marmaray/common/data/avro_payload.py`)
- [x] Write unit tests for AvroPayload (`tests/unit/test_avro_payload.py`)
- [x] Build configuration handling (`mini_marmaray/common/configuration/`)
- [x] Establish common exceptions (`mini_marmaray/common/exceptions.py`)
- [x] Establish logging (`config/logging.yaml` & logging utilities)
- [x] Define source and sink interfaces (`ISource` & `ISink`)
- [x] Write unit tests for remaining foundation components

## Implementation of Phase 1

- AvroPayload (avro_payload.py) — It is the `@dataclass` that serves as the common serialization format between the entire pipeline. Without it every source and sink would have their own format (N×M).
    - `data: dict[str, Any]` : The actual record that is being sent
    - `schema: dict[str, Any] | None` : optional Avro schema
    - `metadata: dict[str, Any]` : per record context like source partition or offset
    - For safety:
        - `__post_init__` : for runtime type check, if it is dict or not other data types not accepted
        - `field(default_factory=dict)` : to prevent shared mutable defaults across instances
        - `to_dict()` : returns a shallow copy so downstream consumers cannot mutate the original record
- Configuration (configuration.py) — A typed key-value settings container loaded from `.properties` file or a dict or a JSON file. It keep the environment specific settings (host, ports, paths, batch size) out of the code.
    - Methods:
        - `get_property()` : for optional keys
        - `get_required_property()` : to fail fast on missing mandatory keys
        - `get int()` / `get_bool()` : to coerce string values safely, like type conversions
        - `get_subset(prefix)` : to filter and strip key prefixes like `get_subset("source.")` to get source related files like source host, ports etc.
- ISource (source.py) — An Abstract Base Class (ABC) defining the read interface for all source connector. It enables polymorphism (one method multiple forms). It’s contract is: for any source to be a Source in mini-marmaray it must have `get_data()` method that hands over `AvroPayload` , `get_data() -> Iterable[AvroPayload]`
- ISink (sink.py) — An Abstract Base Class (ABC) defining the write interface for all the sink connector. It enables polymorphism and decouple all sink, destination connectors like (HDFS, Hudi, Cassandra) can be plugged in without modifying pipeline engine. It’s contract is: for any sink to be a Sink in mini-marmaray it must have `write(data)` method that knows how to receive `AvroPayload`  and write them out
- Exceptions (exceptions.py) — A custom hierarchy rooted at `MarmarayError` (`ConfigurationError` → `MissingConfigurationError`, `DataConversionError`, `SourceError`, `SinkError`, `MetadataError`). This allows upstream orchestration to distinguish fatal config errors from retryable source/sink failures without quitting them silently
- Logging (logging_utils.py) — Wraps Python’s standard `logging` module with a consistent format (`timestamp | level | module | message`) via `configure_logging()` and `get_logger(name)` for traceable execution across distributed tasks
- Initial PySpark Integration (spark_utils.py) — Instead of repeating `SparkSession.builder` everywhere, create a single helper that reads settings from `Configuration` class.

## Phase 2 — Core Data Movement
- [x] Implement WorkUnit
- [x] Implement WorkUnitCalculator
- [x] Implement Source abstraction
- [x] Implement Sink abstraction
- [x] Implement DataConverter
- [x] Set up initial PySpark integration

## Implementation of Phase 2

- WorkUnit (work_unit.py) — A `@dataclass` that represents one discrete slice of source data to process. It holds `id: str` a unique lable for the slide eg. “kafka-orders-p0”, `properties: disct[str, Any]` the slice specific metadata (eg, `start_offset`, `end_offset` , file path or primary key range). It keeps each chunk self-contained so distributed workers (like Spark executor) can read different slices in parallel.
- IWorkUnitCalculator (work_unit_calculator.py) — It is an Abstract Base Class (ABC) that acts as the slicer, it decides how to break a job into WorkUnit slices. It requires `init_previous_run_state(previous_metadata)` that loads checkpoint state from previous run so old data is not reprocessed, and `copute_work_units()` returns a `list[WorkUnit]` which represents the slice to read in the current run.
- DataConverter (data_converter.py) — A generic Abstract Base Class (ABC) `class DataConverter[TInput, TOutput] (ABC)` that translates one record at a time from input type `TInput` to `TOutput` . It keeps format translation isolated from source and sink logic. It has a built in implementation i.e `DictToAvroPayloadConverter` takes a Python dict as input and outputs `AvroPayload` , if the input is not dict then it raises `DataConversionError` , if the input is a dict then passes a `dict(record)` a shallow copy into `AvroPayload` so mutating the original input dict later cannot corrupt the payload.
- InMemorySource (in_memory_source.py) — An implementation of ISource interface that reads from a Python `list[dict]` . Takes `records` and an optional `DataConverter` , `get_data()` loops through the records, runs `self._converter.convert(record)` and yields each `AvroPayload` one by one.
- InMemorySink (in_memory_sink.py) — An implementation of ISink interface that stores output in memory. It maintains `self.records: list[AvroPayload]` buffer, `write(data)` appends incoming `AvroPayload` records into `self.records`

## Phase 3 — Processing Architecture
- [x] Implement ForkOperator
- [x] Implement valid-record processing
- [x] Implement error-record processing
- [x] Implement Spark-based transformations
- [x] Implement sink writing and commit behavior

## Implementation of Phase 3

- ForkOperator (fork_operator.py) — Splits incoming data into valid and error branches without failing the entire batch. Evaluates per item; passing items go to `ForkResult.valid` , while `False` or raised exceptions are wrapped in `ForkError(record, reason, metadata)` and routed to `ForkResult.errors`
- ValidRecordProcessor & ErrorRecordProcessor (record_processors.py) — Handles post-split routing, null safety and error packaging.
    - ValidRecordProcessor — Applies an optional `transform` callable to valid Python records or filters a DataFrame with `F.coalesce(valid_condition, F.lit(False))`
    - ErrorRecordProcessor — Wraps `ForkError` items into timestamped `ErrorRecordEnvelope` objects (with UTC recorded_at, reason and metadata) and routes both `False` and `NULL` DataFrame rows into error branch with a `_fork_error` column so nothing is silently dropped.
- Spark DataFrame Transformations (dataframe_transforms.py) — Defines a composable `DataFrameTransform` ABC (`transform(df) → DataFrame` ) and a sequential `SparkTransformationPipeline` runner (`.add()` / `.run()` )
    - `DropColumnsTransform` : Removes specified columns if present
    - `ColumnRenameTransform` : Renames columns using an `old_name -> new_name` mapping
    - `IngestionTimestampTransform` : Appends a UTC `_ingested_at` timestamp column via `F.current_timestamp()`
    - `ColumnSelectionTransform` : Projects the final output columns in order
- Commitable Sink (commitable_sink.py) - Extends `ISink` with a stages two phase commit lifecycle (`prepare()` → `write()` → `commit()` / `abort()` ) and returns a `CommitResult(commited, records_written, target, metadata)` . `ParquetDataFrameSink` writes the DataFrame to a hidden `.staging_<name>` directory during `write()` , promotes staged files to the target directory on `commit()` , and deletes staging artifacts on `abort()` so partial writes never corrupt the final output.

## Phase 4 — Reliability
- [x] Implement MetadataManager
- [x] Implement checkpointing
- [x] Implement recovery
- [x] Implement retry handling
- [x] Add idempotency considerations
- [x] Implement failure handling
- [x] Write reliability tests

## Implementation of Phase 4

- MetadataManager (metadata_manager.py) — Defines the abstract contract (`load_metadata()` , `get()` , `set()` , `save_metadata()` ) for tracking pipeline state across executions
    - FileMetadataManager — JSON file-backed implementation that stores key-value state in memory and writes atomically on `save_metadata()` by dumping to a `.tmp` file first and renaming it over the target file so crashes never corrupt existing metadata
- Checkpoint  & Recovery (checkpoint_manager.py) — Built on top of `MetadataManager` to track commited progress and resume safely on restart
    - Checkpoint — A `@dataclass` holding `run_id` , `last_offset` , `status` , `updated_at` (UTC), and extra metadata with `to_dict()` / `from_dict()` helpers.
    - CheckpointManager :
        - `save checkpoint(run_id, last_offset, extra)` persists a commited Checkpoint after the sink commit succeeds.
        - `load_checkpoint()` reads the latest saved `Checkpoint` (or `None` if no run has committed yet).
        - `get_recovery_offset(default_offset = 0)` returns the last committed offset so the next job resumes where the previous one stopped or 0 if none exists
- Retry Handling (retry.py) — Handles transient failures (timeouts, temporary blips) without immediately failing pipeline. It contains `RetryPolicy` a frozen `@dataclass` specifying `max_attempts` , `initial_delay_sconds` , `backoff_multiplier` and `retryable_exceptions` .  It contains a function `run_with_retry(operation, policy, sleep_fn)` that executes `operation` , retrying only matching exceptions with exponential backoff between attempts, and re-raises the final error once `max_attempts` is exhausted.
- Idempotency (idempotency.py) — Prevents duplicate work if a batch is retried or restarted after already succeeding. `IdempotencyTracker` stores committed keys in `Metadata Manager` under `processed_idempotency_keys` . `has_processed(key)` checks if a key ran previously, `mark_processed(key)` persists it automatically and `run_once(key, operation)` returns (`executed, result` ) skipping the operation when the key is already recorded.
- Failure Handling (failure_handler.py) — Handles terminal failures cleanly after retries are exhausted. It contains `FailureRecord` which is a frozen `@dataclass` capturing `stage`, `error_type`, `message`, `run_id` , `occured_at` (UTC), and `metadata` . `FailureHandler.handle_failure(...)` is there to do the cleanup job it calls `sink.abort()` to remove `.staging_*` artifacts, constructs `FailureRecord` and persists it under `last_failure` via `MetadataManager` .

## Phase 5 — Orchestration
- [x] Implement JobDag
- [x] Implement JobManager
- [x] Implement job lifecycle management
- [x] Implement metrics
- [x] Implement reporting
- [x] Implement status tracking

## Implementation of Phase 5

- JobDag (job_dag.py) — Defines the dependency-ordered execution plan for the pipeline as Directed Acyclic Graph (DAG).
    - JobNode — A `@dataclass` representing a runnable unit of work with `name` , `action` callable and upstream `dependencies`
    - JobDag — Manages node registration via `add_job()` / `get_job()` and runs topological sorting (`get_eexecution_order()` ) using Kahn’s algorithm raising a `ValueError` if any missing dependency or circular dependency detected.
- JobManager (job_manager.py) — Executes a `JobDag` in topological order and manages each job’s lifecycle state.
    - JobStatus — A `StrEnum` defining the five lifecycle states i.e `pending` , `running` , `succeeded` , `failed` , and `skipped`
    - JobExecutionRecord — Tracks `job_name` , `status` , `started_at` / `finished_at` (UTC) and `error` message
    - JobManager.run() —  Runs each job sequentially, recording timestamps and transition stated from `pending` → `running` → `succeeded` (of `failed` ). If any job raises an exception, execution halts and remaining dependent jobs are marked `skipped`
- Metrics (metrics.py) — Captures timing, outcome counts and custom pipeline counters. It contains `JobMetrics` i.e a `@dataclass` storing `total_jobs` , `succeeded` , `failed` , `skipped` , `job_duration_ms` and custom `counters` with a `to_dict()` helper.  It has `MetricsCollector` that exposes `increment(name, value)` / `get_counter(name)` for custom metrics (like `record_read` or `record_written` )  and `collect(records)` to compute the final `JobMetrics` summary from  `JobManager` execution records.
- Status Tracking (status_tracker.py) —Maintains a serializable view of job states and run health. It contains `StatusTracker` that syncs from execution records via `sync_from_records(records)` (or updates individually via `update()` ), exposes quick checks like `has_failure()` and `is_complete()` , and returns a JSON-ready `job_name -> status_value`  mapping via `snapshot()` .
- Reporting (reporting.py) — Combines execution outcomes, metrics, and status snapshots into a single structured summary.
    - PipelineReport — Frozen `@dataclass` holding `run_id` , `overall_status` (`succeeded` or `failed` ), `generated_at` , `statuses` , `metrics` , and `errors` with `to_dict()` and `to_json()` serializers.
    - JobReporter.build_report(…) — Syncs the `StatusTracker` , determines the overall run status, extracts any job errors, and returns the finalized `PipelineReport`

## Phase 6 — Connectors
- [x] File-based source and sink
- [x] Kafka source and sink
- [x] HDFS integration
- [x] Hive integration (where appropriate)
- [x] Hudi integration
- [x] Cassandra integration
- [ ] Additional connectors as needed

## Implementation of Phase 6

- FileSource & FileSink (file_connector.py) — Local file I/O for JSON Lines (`.jsonl`) and CSV (`.csv`). `FileSource` implements `ISource.get_data()` with `offset` and `limit` slicing so reads can resume from a checkpoint. `FileSink` implements `ISink.write()` using atomic writes, first writes to a `.tmp` file first then swaps it into place with `replace()`  so a mid-write crash never leaves a corrupted file
- KafkaSource  KafkaSink (kafka_connector.py) — Streaming connector using injected client protocols (`KafkaConsumerProtocol` / `KafkaProducerProtocol` ) so it can be unit-tested without running brokers. `KafkaSource` polls messages from a topic starting at `min_offset` , JSON decodes payloads into dicts and tracks `last_offset` for checkpoint. `KafkaSink` JSON encodes dicts to bytes, optionally extracts a partition key (`key_field` ), sends them to the topic, and calls `flush()` to guarantee delivery before returning
- HDFSSource & HDFSSink (hdfs_connector.py) — Distributed file storage connector backed by `HDFSClientProtocol` . `HDFSSource` checks if the path exists, reads UTF-8 JSONL bytes and supports `offest` and `limit` slicing. `HDFSSink` writes JSONL bytes to a `.tmp` staging path in HDFS and atomically calls `rename()` to the final destination
- HiveSource & HiveSink (hive_connector.py) — Batch SQL table connector backed by `HiveClientProtocol` . `HiveSource` builds a HiveQL `SELECT` query (`columns` , `where` , `limit` ) and returns rows as dicts. `HiveSink` builds a HiveQL `INSERT INTO` / `INSERT OVERWRITE` statement with optional `PARTITION(...)` clauses and safe literal escaping (skips empty batches)
- HudiSource & HudiSink (hudi_connector.py) — Lakehouse connector for upserts and incremental reads backed by `HudiClientProtocol` . `HudiSource` supports both snapshot reads (full current state) and `incremental` reads (changes since a `begin_instant` timestamp). `HudiSink` uses `HudiWriteConfig` (`table_name, table_path, record_key_field, precombined_field, operation, table_type` ) to translate settings into standard `hoodie.*` options for `COPY_ON_WRITE` or `MERGE_ON_READ` writes
- CassandraSource & CassandraSink (cassandra_connector.py) — NoSQL wide-column connector backed by `CassandraClientProtocol` . `CassandraSource` builds a CQL `SELECT` query for `keyspace.table` with optional `columns` , `where` and `limit` . `CassandraSink` uses parameterized CQL `INSERT ... VALUES (%s, ....)` statements with optional `USING TTL <seconds>` for automatic row expiration

## Phase 7 — Validation Against Original Marmaray
- [x] Compare architecture
- [x] Compare component responsibilities
- [x] Compare data flow
- [x] Compare error handling
- [x] Compare metadata behavior
- [x] Compare checkpointing
- [x] Compare retry behavior
- [x] Compare connector functionality
- [x] Compare job lifecycle
- [x] Document intentional differences between Java and Python implementations

## Implementation of Phase 7
| Phase 7 Area | `mini-marmaray` (What You Built) | Original Marmaray (Uber) | Intentional Difference |
| :--- | :--- | :--- | :--- |
| **Architecture & Components** | Modular Python layers: `sources/`, `sinks/`, `transformations/`, `reliability/`, `metadata/`, `job/`, `connectors/`. | Java/Spark multi-module Maven repo (`marmaray-common`, `marmaray-jobs`, etc.). | Single lightweight Python package with `Protocol`-based DI instead of heavy JVM/Guice wiring. |
| **Data Flow** | `ISource.get_data()` → `ForkOperator` / processors → `ISink.write()` inside a `JobDag`. | `IWorkUnitCalculator` → Spark RDD/DataFrame pipeline → `ISink` with Avro payloads. | Works both in-memory (pure Python dicts/Avro payloads) and with Spark, so unit tests run in milliseconds. |
| **Error Handling & Retries** | `RetryPolicy` (backoff), `FailureHandler`, `IdempotencyTracker`. | Built-in retry configs and error tables (e.g., Cassandra/Hive error sinks). | Explicit, composable helper classes instead of tightly coupled Spark job wrappers. |
| **Metadata & Checkpointing** | `MetadataManager` + `CheckpointManager` (offset recovery). | Persistent metadata manager backed by external stores (HDFS/Hive/ZK). | Clean abstraction ready for external stores; file/in-memory by default for local dev. |
| **Connectors** | `File`, `Kafka`, `HDFS`, `Hive`, `Hudi`, `Cassandra` behind client `Protocol`s. | Native Java clients for Kafka, HDFS, Hive, Hudi, Cassandra. | Zero hard broker/cluster dependencies for testing; swap real drivers in production. |
| **Job Lifecycle & Reporting** | `JobDag` (topological sort) → `JobManager` (`pending` → `running` → `succeeded`/`failed`/`skipped`) → `MetricsCollector` + `StatusTracker` + `JobReporter`. | `JobManager` + `JobDag` + metrics/status reporting to Graphite/logs. | Structured `PipelineReport` JSON output built directly in. |

## Phase 8 — Distributed & Petabyte-Scale Data Plane

- [x]  Define distributed data contract (lazy PySpark DataFrame / Arrow batches instead of `list[dict]`)
- [x]  Add distributed transform layer (PySpark native expressions / Arrow UDFs in place of Python loops)
- [x]  Upgrade file and HDFS connectors to columnar formats (Parquet / Avro with ZSTD/Snappy compression)
- [x]  Add lakehouse table support (Apache Iceberg / Hudi / Delta Lake with ACID commits and incremental reads)
- [x]  Implement partitioned Kafka streaming connector (Spark Structured Streaming with parallel partition reads)
- [x]  Replace row-by-row Cassandra/Hive writes with distributed bulk loading
- [x]  Upgrade `CheckpointManager` and `MetadataManager` to durable, partition-level atomic storage
- [x]  Add Dead-Letter Queue (DLQ) / quarantine routing for malformed records
- [x]  Configure Spark AQE, skew handling (key salting), and shuffle/memory tuning
- [x]  Export stage- and partition-level observability metrics (OpenTelemetry / Prometheus)
- [x]  Build a reproducible benchmark suite (10 GB → 100 GB → 1 TB throughput, latency, memory)

## Implementation of Phase 8

- **__init__.**py  — It is the public barrel file. It re-exports the dataclasses, transformers, loaders, state managers, DLQ helpers, tuning configs, and metrics records so callers import from one namespace instead of memorizing internal submodules.
- contract.py — Defines the data shapes and invariants (typically frozen dataclasses or types schemas) for partitions, work unit, and batch metadata. Internally it guards against missing keys, negative counts or mismatches schema version before I/O starts. It contains:
    - DistributedDataset — A wrapper that holds a PySpark DataFrame along with details such as it’s name, partition columns, watermark and metadata
    - Source, Transform and Sink Interfaces — The expected methods for reading data, transforming it, and writing it. These methods are contracts that other components can implement
    - validate_required_comuns — A function that raises an error if a DataFrame is missing any required columns before running the operation
- storage.py — Wraps filesystem and object-store path math, directory sizing, cleanup and layout conventions. Instead of scattering `Path` joins and `rglob` byte counters across job, it centralizes how output folders and part files are inspected. **It provides components for reading and writing distributed data files using Spark.** It contains:
    - ColumnarStorageConfig — describes the file path, format (Parquet or Avro), compression, write mode and optional partitioning
    - DistributedFileColumnarSource, DistributedHDFSColumnarSource — the source classes read files into a Spark DataFrame, for the HDFS it just checks the HDFS URI.
    - DistributedFileColumnarSink, DistributedHDFSColumnarSink — the sink classes write a Spark DataFrame to files, for HDFS it just checks the HDFS URI.
- transform.py — Houses distributed data shaping most notably `KeySaltingTransform` - Internally it appends a salt bucket column (derived from a hash modulo `salt_buckets` or `key_columns` ) so hot keys spread across partitions during shuffles and joins, then lets downstream stages strip or aggregate back. They are lazy in nature and initiates when a Spark action is called. It contains:
    - SelectColumnsTransform — Selects a column for transformation
    - RenameColumnsTransform — Renaming of a column
    - FilterExprTransform — Filters row using a SparkSQL condition
    - ArrowUDFTransform — Apply a vectorized Arrow/Pandas UDF for logic that’s difficult to express with PySpark’s built in functions
    - NativeColumnTransform — Adds or replaces a column using Spark expressions.
    - TransformPipeline — Runs several transforms in order
- lakehouse.py — Models table-level concepts (snapshots, partition specs, compaction/write intents, compression defaults like ZSTD). It acts as a metadata friendly facade over raw Parquet fields rather than locking you into one vendor SDK. It provides Spark components for reading from and writing to Delta Lake, Iceberg, Hudi tables.
    - LakehouseTableConfig — holds table settings such as path, format, write mode, partition columns and merge key
    - DistributedLakehouseSource — reads a table as a snapshot or with a starting version or snapshot ID, reads incrementally
    - DistributedLakehouseSink — writes a DataFrame to a table with options for append, overwrite, or merge-style writes.
    - make_lakehouse_config — is a helper for creating the configuration
- kafka_streaming.py — Captures streaming micro batch contracts: offset ranges, watermark/window boundaries and consumer to lakehouse handoff metadata so stream runs can share the same reporting vocubulary as batch runs. In short it connects Kafka topics to Spark Structured Streaming.
    - KafkaStreamingConfig — holds settings such as Kafka servers, topic, starting offsets, checkpoint location and read/write options
    - DistributedKafkaStreamingSource — reads records from a Kafka topic as a streaming DataFrame
    - DistributedKafkaStreamingSink — writes a streaming DataFrame to Kafka and requires a checkpoint location so Spark can track progress and recover
- bulk_loaders.py — Replaces slow row-by-row sink writes with chunked/batched or partition-parallel load abstractions. Internally it groups records into flushable chunks and tracks per-chunk row/byte counts so sink can absorb higher throughput without per-record RPC overhead. It a module for writing Spark DataFrames to Cassandra or Hive in parallel. It contains:
    - CassandraBulkConfig — stores and checks Cassandra settings, such as keyspace, table, batch size, and consistency level
    - DistributedCassandraBulkSink — uses Spark’s Cassandra connector to write the DataFrame to Cassandra
    - HiveBulkConfig — stores and checks Hive settings, such as database, table, file format, compression and partitioning
    - DistributedHiveBulkSink — writes the DataFrame to a Hive table, either by saving the table or inserting into it
- state.py — Implements partition-level checkpointing and atomic state transitions. Instead of a single “job succeeded” flag, it records per-partition completion markers and commit state so retries only redo unfinished slices. **It provides storage for checkpoints and metadata, tracks progress such as offsets for individual stream partitions and saves versioned data so updates can detect conflicts instead of silently overwriting newer state.** It contains:
    - StateVersionConflictError — signals that a write used an outdated version
    - AtomicStateStoreProtocol — defines the basic store operations: read a value and update it with a version check
    - InMemoryAtomicStateStore — implements that store in memory, mainly for fast tests
    - LocalAtomicFileStateStore — saves state in local JSON files, using temporary-file replacement when writing
    - PartitionCheckpoint — represents a job’s saved offsets for its partitions along with a verssion
    - PartitionCheckpointManager — loads checkpoints and updates one partition’s offset at a time
    - DistributedMetadataManager — reads and updates versioned metadata for a named job or dataset. Updates use compare-and-swap, so stale writes are rejected
- dlq.py — Routes malformed or schema violating records to a quarantine/dead letter sink with error reasons and counts. Internally it separates the “good path” path from rejected payloads so one poison row does not abort a multi million row run. It contains:
    - QuarantineResult — holds the two resulting DataFrames: valid and quarantined
    - DLQPolicy — stores the rule that defines valid records, plus a default error reason. It rejects blank values.
    - QuarantineRouter — applies the rule to split a DataFrame into valid and quarantined rows
    - DLQWriter — writes valid rows to the primary sink and quarantined rows to the DLQ sink
- tuning.py — Holds `SparkTuningConfig` and `apply_spark_tuning` . Internally it builds a dictionary of Spark/SQL settings (AQE enabled, partition coalescing, skew-join thresholds, advisory partition sizes, shuffle partitions) and applies them to a `SparkSession`, the exact layer that needed static-vs-runtime filtering on `local[*]` . It holds the Spark settings and helper transforms for improving performance, especially when data is unevenly distributed across partitions.
    - SparkConfSetterProtocol — describes the Spark configuration setting method the code needs
    - SparkTunableSessionProtocol —describes the small part of a Spark session needed to apply settings
    - SparkTuningConfig — stores and validates settings for Adaptive Query Execution (AQE), shuffle partitions, memory, and other Spark options. It can convert them into Spark configuration entries
    - apply_spark_tuning — applies the configuration entries to Spark session
    - KeySaltingTransform — adds a deterministic salt value to rows based on key columns, helping spread hot keys across partitions
    - SaltUnsaltingTransformer — drops the temporary salt column after it is no longer needed
- observability.py — Implements `DistributedMetricsRecorder` and `StageMetrics` . Internally `stage_timer` uses a context manager with monotonic timing (`perf_counter` ) to record `duration_seconds` , `rows_processed` , `rows_quarantined` , `bytes_written` and `status` per stage for export to Prometheus/OpenTelemetry-style payloads or JSON reports
    - StageMetrics — records a stage’s duration, processed and quarantined row counts, bytes written, and status
    - PartitionMetrics — records a partition’s offset, lag, and processing time
    - MetricsExporterProtocol — defines the methods an exporter needs to provide for stage and partition metrics
    - PrometheusTextExporter — formats metrics as Prometheus exposition text
    - OpenTelemetryPayloadExporter — formats metrics as JSON compatible, OpenTelemetry-style data
    - _StageTimeState - holds counts and status while a stage is being timed
    - DistributedMetricsRecorder — collects stage and partition metrics, times stages with a context manager and exports the collected metrics

## Enhancements for the single processor architecture

- Issue [#53](https://github.com/abhirajadhikary06/mini-marmaray/issues/53)
    
    Problem: Spark uses three-valued logic (`True` , `False` , `NULL` ). When a validation condition evaluated to `NULL` , both `valid_df`  and `error_df` dropped the row, causing silent data loss.
    
    Fix: Wrapped the condition with `F.coalesce(valid_condition, F.lit(False))` so `NULL` rows always route to `error_df` . Added a regression test proving zero rows are lost.
    
- Issue [#54](https://github.com/abhirajadhikary06/mini-marmaray/issues/54)
    
    Problem: `FileSource` skipped blank JSONL lines but `enumarate(handle)` sill counted them as physical line numbers, breaking pagination whenever blank lines existed
    
    Fix: Filtered out empty lines before enumerating so offset and limit count only actual non-empty records. Added a unit test with blank lines

- Issue [#55](https://github.com/abhirajadhikary06/mini-marmaray/issues/55)
    
    Problem: Resuing a fixed `.staging_<name>` folder risked leaking leftover files from crashed runs. Worse `overwrite` deleted the old output before moving the new files in, risking total data loss if promotion failed
    
    Fix: Created a clean, unique UUID-suffixed staging folder in `prepare()` . On `overwrite` the old output moves to a temporary backup and is restored if promotion fails, only deleting the backup after success. Added tests for stale staging and promotion failure

- Issue [#56](https://github.com/abhirajadhikary06/mini-marmaray/issues/56)
    
    Problem: `KafkaSource` didn’t inherit from `ISource` and returned raw dicts instead of `AvroPayload` . `KafkaMessage` lacked a `partition` field, so multi-partition offsets collided
    
    Fix: Inherited `KafkaSource` from `ISource` , returned `AvroPayload` objects with `topic` , `partition` and `offset` metadata, added `partition: int = 0` to `KafkaMessage` and tracked per-partition offsets in `last_offsets`

- Issue [#57](https://github.com/abhirajadhikary06/mini-marmaray/issues/57)
    
    Problem: Operations ran before saving the idempotency key, so a crash right after a successful write could trigger a duplicate on restart. Malformed saved key metadata also silently returned `[]` 
    
    Fix: Saved the key as **in-flight** before running the operation, cleared it only if the operation itself failed, and raised `IdempotencyStateError` if a key is stuck in-flight or if saved metadata isn’t a `list[str]`

- Issue [#58](https://github.com/abhirajadhikary06/mini-marmaray/issues/58)
    
    Problem: Table/database/keyspace/column identifiers and raw `where` filters were interpolated directly into query strings
    
    Fix: Added strict identifier validation (`^[A-Za-z_][A-Za-z0-9_]*$` ), rejected SQL comment/terminator token (`;`, `--`, `/*` ) in `where` clause, and added bound `where_params` support to `CassandraSource`

- Issue [#59](https://github.com/abhirajadhikary06/mini-marmaray/issues/59)

    Problem: `cleanup()` ran before persisting the `FailureRecord`. If cleanup failed the original root-cause error was lost.
    
    Fix: Persisted the original `FailureRecord` first, then ran `cleanup()` inside a `try/except` . If cleanup also fails, its error details are saved under `metadata["cleanup_error"]` so both errors are kept

- Issue [#60](https://github.com/abhirajadhikary06/mini-marmaray/issues/60)
    
    Problem: `JobManager` and `IWorkUnitCalculator` existed without a single runner wiring the Phases 1 to 7 components together
    
    Fix: Added `PipelineRunner` on top of `JobDag/JobManager` to connect work-unit planning, `ISource` , `ForkOperator` and record processors, `ISink` / `CommitableSink` , retires,  `FailureHandler` , and checkpointing. Included a runnable example and unit test

- Issue [#61](https://github.com/abhirajadhikary06/mini-marmaray/issues/61)
    
    Problem: `FileSource(read(), get_data())` , `FileSink.write()` , and `ForkOperator.fork_records()` were loading entire dataset into Python lists in memory. On large files that quickly causes high memory pressure or out of memory crashes
    
    Fix: Added lazy generator/iterator and bounded-batch APIs (`iter_records()` , `iter_data()` , `iter_chunks()` on `FileSource` ; streaming writes in `FileSink.write()` ; `iter_fork_records()` and `fork_chunks()` on `ForkOperator` ) while keeping the old list-returning methods working as wrappers around them

- Issue [#62](https://github.com/abhirajadhikary06/mini-marmaray/issues/62)
    
    Problem: `AvroPayload` held a `schema` dict and mentioned `fastavro` in docs, but didn’t actually validate records against the schema or serialize/deserialize real Avro wire bytes
    
    Fix: Rewired `AvroPayload` to compile schemas with `fastavro.schema.parse_schema` , validate records in `validate_schema()` (raising `AvroSchemaValidationError` ), and add schemaless binary round-trips via `to_avro_bytes()` and `from_avro_bytes()`

- Issue [#63](https://github.com/abhirajadhikary06/mini-marmaray/issues/63)
    
    Problem: Connector modules mostly defined client protocols (great for fakes/tests), leaving it unclear what was protocol-only and lacking optional real-client adapters.
    
    Fix: Planned the phased rollout so protocol contracts stay stable while connectors are added, followed by optionsl `pyproject.toml` extras (`kafka` , `hive` , `cassandra` ), lazy-imported adapter classes with clear `ImportError` messages, mocked SDK unit tests and README matric updates

- Issue [#64](https://github.com/abhirajadhikary06/mini-marmaray/issues/64)
    
    Problem: `CheckpointManager` lacked tests simulating real process restarts around the two riskiest failure points: crashing before sink commit and crashing after sink commit before saving the checkpoint
    
    Fix: Added `tests/unit/test_checkpoint_manager_restart.py`  using `FileMetadataManager` / `CheckpointManager` / `IdempotencyTracker` instances to verify no data loss on pre-commit failure and no silent duplicate write on post commit failure

- Issue [#65](https://github.com/abhirajadhikary06/mini-marmaray/issues/65)
    
    Problem: `JobManager.run()` could hang forever on a stuck job, had no clen stop hook between DAG stages, omitted `run_id` in logs and risked leaking secrets in errors or logs
    
    Fix: Added `run_id` correlation in logs, per-job timeouts via a single-worker `ThreadPoolExecutor` , graceful shutdown via `stop_event` / `request_shutdown()` (marking remaining nodes `SKIPPED` ) and regex/key redaction (`sanitize_log_text` , `is_sensitive_key` , `redact_mapping` )

- Issue [#66](https://github.com/abhirajadhikary06/mini-marmaray/issues/66)
    
    Problem: `Configuration` stored key-value settings without a built-in way to mask sensitive entries before printing or logging them
    
    Fix: Added `REDACTED_VALUE` , `is_sensitive_key()` , `redact_mapping()` , and `Configuration.redacted_properties()` in `mini_marmaray/common/configuration/configuration.py` so credentials show up as `***REDACTED***`

- Issue [#67](https://github.com/abhirajadhikary06/mini-marmaray/issues/67)
    
    Problem: `pyproject.toml` already configured Ruff, Mypy and Pytest but there was no Github Actions workflow enforcing them with Java/PySpark or checking package builds
    
    Fix: Added `.github/workflows/ci.yml` running a Python version matrix (`3.12` , `3.13` ), Temuring JDK 17 for PySpark, `uv` lockfile-aware installs , Ruff lint/format checks, Mypy, Pytest and a downstream package build/artifact job

- Issue [#68](https://github.com/abhirajadhikary06/mini-marmaray/issues/68)
    
    Problem: Pull requests needed a dedicated check gate strictly enforcing locked dependency installs, static checks, `test/unit` , and package builds across supported Python versions 
    
    Fix: Added `.github/workflows/pr-checks.yml` with PR concurrency cancellation, `uv` frozen/locked installs (requiring `uv.lock` ), Temuring JDK 17, Ruff, Mypy, `pytest tests/unit` and a `package-build` job

- Issues [#69](https://github.com/abhirajadhikary06/mini-marmaray/issues/69), [#70](https://github.com/abhirajadhikary06/mini-marmaray/issues/70), [#71](https://github.com/abhirajadhikary06/mini-marmaray/issues/71), [#72](https://github.com/abhirajadhikary06/mini-marmaray/issues/72)
    
    Problem: `mini-marmaray` lacked optional, production friendly connectors for common storage, database and API-systems forcing users to rely on protocol stubs or write custom I/O, risking hard-coded credentials, unbounded memory reafs, SQL injection, and unresumable API pagination, while bloating core dependencies if drivers were always required
    
    Fix: Added four lazy-loaded, protocol testable connectors under separate optional `pyproject.toml` extras (`s3` , `postgres` , `http` , `duckdb` plus `all` ), exported them from `mini_marmaray/common/connectors/**init**.py` , and shipped unit tests plus local smoke verification:
    
    - S3/MinIO — `S3Config` , `S3Source` and `S3Sink` with JSONL/Parquet streaming reads, chenked writes, env-based credentials, path-stle addressing for MinIO, `docker-compose.minio.yml` and `scripts/smoke_minio.py`
    - PostreSQL — `PostgresConfig` , `PostgresSource` , and `PostgresSink` with strict SQL identifier validation, `%s` parameterized queries, incremental cursor reads, bounded `fetchmany/executemany` batching, `docker-compose.postgres.yml` and `scripts/smoke_postgres.py`
    - HTTP/REST — `HttpSource` (source-only) with cursor, offset and page pagination, configurable auth (bearer, API key, basic), rate limiting, timeouts, `Retry-After` / backoff retries, save/restore cursor state, and credential/payload redaction in logs
    - DuckDB — `DuckDBSource` and `DuckDBSink` supporting in-memory and file-backed databases, parameterized queries returning `AvroPayload` , bounded batch writes, optional table creation `examples/duckdb_pipeline_example.py` , and `scripts/smoke_duckdb.py` with gaurded cursor cleanup

## Enhancement for distributed architecture

- Issue[#85](https://github.com/abhirajadhikary06/mini-marmaray/issues/85)
    
    Problem: Invalid or bad records could be dropped silently or routed without clear reason tracking and policy checks
    
    Fix: Enforce explicit quarantine rules and error reasons so rejected records land clearly in the DLQ path instead of disappearing

- Issue[#86](https://github.com/abhirajadhikary06/mini-marmaray/issues/86)
    
    Problem: Lakehouse writes lacked consistent validation around table formats, keys, and merge/overwrite modes before hitting storage
    
    Fix: Centralized lakehouse configuration and write-mode checks so Delta, Iceberg, or Parquet skinks fail early on bad config

- Issue[#87](https://github.com/abhirajadhikary06/mini-marmaray/issues/87)
    
    Problem: `DistributedKafkaStreamingSink.write()` started a Spark stream and threw away the returned query handle, making it impossible to check status, stop cleanly, wait on completion, or inspect failures and missing checkpoint locations weren’t surfaced clearly enough
    
    Fix: Retain and return the Spark `StreamingQuery` handle add `status()` , `stop()` and `wait()` helpers, tighten `checkpoint_location` validation and test stopped and failed queries

- Issue[#88](https://github.com/abhirajadhikary06/mini-marmaray/issues/88)
    
    Problem: Multiple processes updating file-backed checkpoints could race on temp files, clobber writes or leave broken `.tmp` files behind if a save crashed mid-way
    
    Fix: Guard reads and compare-and-swap writes with per-key file locks (`flock` ), write to unique temp files with `fsync` plus atomic `os.replace` , clean up failed temp files and add multi-process and interrupted-save tests

- Issue[#89](https://github.com/abhirajadhikary06/mini-marmaray/issues/89)
    
    Problem: Raw label values containing quotes, backslashes or newlines could break Prometheus exposition syntax or inject extra metric lines
    
    Fix: Escape `\` , `"` , `\n`  in stage and partition label values before formatting and test special characters

- Issue[#90](https://github.com/abhirajadhikary06/mini-marmaray/issues/90)
    
    Problem: Observability only formatted text or JSON payloads couldn’t ship metrics to Prometheus or OpenTelemetry without forcing heavy SDKs on everyone
    
    Fix: Keep the text/JSON formatters intact, declare optional `prometheus` and `otel` extras in `pyproject.toml` , and add lazy-loaded exporters with clear install errors when missing

- Issue[#91](https://github.com/abhirajadhikary06/mini-marmaray/issues/91)
    
    Problem: UDF transforms lacked a clear split between scalar and Pandas/Arrow UDFs, didn’t catch bad/duplicate columns or non-callable UDFs and lacked Spark execution tests
    
    Fix: Add `ScalarUDFTransform` , expand `ArrowUDFTransform` with `UDFSpec` and input/ouptut validation (including null checks) and add Spark integration tests

- Issue[#92](https://github.com/abhirajadhikary06/mini-marmaray/issues/92)
    
    Problem: Database, keysapce, table, partition and DataFrame column names passed into bulk loaders weren’t strictly checked against injection or invalid characters
    
    Fix: Validate identifiers and reject duplicate partition columns before writing with unit tests covering invalid names

- Issue[#93](https://github.com/abhirajadhikary06/mini-marmaray/issues/93)
    
    Problem: There was no end-to-end check for read, transform, quarantine, write and checkpoint recovery after failed write and putting external/runtime tests in unit runs would slow or break them
    
    Fix: Add a gated integration test under `tests/integration/test_distributed_pipeline.py` and write it into CI separately from unit test

- Issue[#94](https://github.com/abhirajadhikary06/mini-marmaray/issues/94)
    
    Problem: `10GB` , `100GB` , `1TB` runs lacked repeatable commands, consolidated comparisons and clear separation between measured and estimated numbers
    
    Fix: Add `benchmarks/run_phase8_benchmarks.py` writing a single JSON and Markdown summary in `artifacts/benchamarks/` with explicit `mode` labels

- Issue[#95](https://github.com/abhirajadhikary06/mini-marmaray/issues/95)
    
    Problem: Contributors has no single runnable example showing input, transforms, DLQ routing, lakehouse sink setup, checkpoints and metrics together
    
    Fix: Add `examples/distirbuted_pipeline_example.py` (with a fallable when PySpark isn’t installed) and document local usage in `README.md`

- Issue[#96](https://github.com/abhirajadhikary06/mini-marmaray/issues/96)
    
    Problem: Pull requests and CI runs didn’t execute a Spark pipeline smoke check, run a short benchmark check or upload benchmark artifacts for inspeaction
    
    Fix: Add a smoke check, a short `10GB` benchmark step and `actions/upload-arctifact` to `.github/workflows/pr-checks.yml` and `.github/workflows/ci.yml`

## User Facing Solutions (PythonSDK, yaml - CLI, WebUI)

- Issue[#97](https://github.com/abhirajadhikary06/mini-marmaray/issues/97)
    
    Solution: Gave users a clean Python class (`DistributedPipeline` ) and result object (`PipelineResult` ) to run Spark transforms, track valid/bad rows, save checkpoints, and get metrics without wiring low-lwvel pieces by hand

- Issue[#98](https://github.com/abhirajadhikary06/mini-marmaray/issues/98)
    
    Solution: Lets user define pipeline in YAML files and run/check them from the terminal using the marmaray commands

- Issue[#99](https://github.com/abhirajadhikary06/mini-marmaray/issues/99)
    
    Solution: Added a small browser dashboard (`marmaray-ui` ) to browse configs, check validation and view saved checkpoint state

## UI/UX Enhancement

- Issue[#100](https://github.com/abhirajadhikary06/mini-marmaray/issues/100)
    
    Solution: Taught `service.py` to turn a YAML pipeline into a step-by-step flow (`source` → `transforms` → `DLQ` → `sink` → `checkpoint` ) scan folders for checkpoints and parse Prometheus text into chatable numbers
    
- Issue[#101](https://github.com/abhirajadhikary06/mini-marmaray/issues/101)
    
    Solution: Added backend routes for graph, all checkpoint, metrics snapshot, and safe dry runs along with server side and client side errors
    
- Issue[#102](https://github.com/abhirajadhikary06/mini-marmaray/issues/102)
    
    Solution: Replaced the plain JSON dump with a dark UI featuring top counters, a searchable job list, a pan/zoom SVG pipeline diagram, and a side inspector drawer
    
- Issue[#103](https://github.com/abhirajadhikary06/mini-marmaray/issues/103)
    
    Solution: Upgraded the checkpoints view with per-partition offsets and versions, added a dry-run button and added Area/Line/Bar toggles for metric charts
    
- Issue[#104](https://github.com/abhirajadhikary06/mini-marmaray/issues/104)
    
    Solution: Added more automates tests (including edge cases and errors), verified lint/type/test checks and updated the Local Web UI docs