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

## Phase 2 — Core Data Movement
- [ ] Implement WorkUnit
- [ ] Implement WorkUnitCalculator
- [ ] Implement Source abstraction
- [ ] Implement Sink abstraction
- [ ] Implement DataConverter
- [ ] Set up initial PySpark integration

## Phase 3 — Processing Architecture
- [ ] Implement ForkOperator
- [ ] Implement valid-record processing
- [ ] Implement error-record processing
- [ ] Implement Spark-based transformations
- [ ] Implement sink writing and commit behavior

## Phase 4 — Reliability
- [ ] Implement MetadataManager
- [ ] Implement checkpointing
- [ ] Implement recovery
- [ ] Implement retry handling
- [ ] Add idempotency considerations
- [ ] Implement failure handling
- [ ] Write reliability tests

## Phase 5 — Orchestration
- [ ] Implement JobDag
- [ ] Implement JobManager
- [ ] Implement job lifecycle management
- [ ] Implement metrics
- [ ] Implement reporting
- [ ] Implement status tracking

## Phase 6 — Connectors
- [ ] File-based source and sink
- [ ] Kafka source and sink
- [ ] HDFS integration
- [ ] Hive integration (where appropriate)
- [ ] Hudi integration
- [ ] Cassandra integration
- [ ] Additional connectors as needed

## Phase 7 — Validation Against Original Marmaray
- [ ] Compare architecture
- [ ] Compare component responsibilities
- [ ] Compare data flow
- [ ] Compare error handling
- [ ] Compare metadata behavior
- [ ] Compare checkpointing
- [ ] Compare retry behavior
- [ ] Compare connector functionality
- [ ] Compare job lifecycle
- [ ] Document intentional differences between Java and Python implementations

## Phase 8 — Improvements and New Features
- [ ] Identify limitations in original Marmaray
- [ ] Investigate modern data engineering requirements
- [ ] Evaluate improvements
- [ ] Prioritize features
- [ ] Design extensions
- [ ] Implement and benchmark them