"""Unit tests for AvroPayload."""

import json

import pytest

from mini_marmaray.common.data.avro_payload import AvroPayload, AvroSchemaValidationError

SAMPLE_SCHEMA = {
    "type": "record",
    "name": "User",
    "fields": [
        {"name": "id", "type": "int"},
        {"name": "name", "type": "string"},
    ],
}


def test_avro_payload_basic_creation() -> None:
    payload = AvroPayload(data={"id": 1, "name": "Abhiraj"}, schema=SAMPLE_SCHEMA)

    assert payload.get_field("id") == 1
    assert payload.get_field("name") == "Abhiraj"
    assert payload.get_field("missing", "fallback") == "fallback"
    assert payload.metadata == {}


def test_avro_payload_metadata_isolation() -> None:
    first = AvroPayload(data={"id": 1})
    second = AvroPayload(data={"id": 2})

    first.metadata["source"] = "kafka"
    assert second.metadata == {}
    assert first.get_metadata("source") == "kafka"
    assert second.get_metadata("source", "unknown") == "unknown"


def test_avro_payload_schema_json() -> None:
    payload_with_schema = AvroPayload(data={"id": 1}, schema=SAMPLE_SCHEMA)
    payload_without_schema = AvroPayload(data={"id": 1})

    assert payload_with_schema.schema_json == json.dumps(SAMPLE_SCHEMA, sort_keys=True)
    assert payload_without_schema.schema_json is None


def test_avro_payload_to_dict_returns_copy() -> None:
    payload = AvroPayload(data={"id": 1, "name": "Test"})
    exported = payload.to_dict()
    exported["name"] = "Modified"

    assert payload.get_field("name") == "Test"


def test_avro_payload_invalid_types_raise() -> None:
    with pytest.raises(TypeError, match="data must be a dict"):
        AvroPayload(data="not-a-dict")  # type: ignore[arg-type]

    with pytest.raises(TypeError, match="schema must be a dict or None"):
        AvroPayload(data={"id": 1}, schema="invalid")  # type: ignore[arg-type]

    with pytest.raises(TypeError, match="metadata must be a dict"):
        AvroPayload(data={"id": 1}, metadata=["bad"])  # type: ignore[arg-type]


def test_avro_payload_fastavro_validation_and_roundtrip() -> None:
    payload = AvroPayload(
        data={"id": 1, "name": "Abhiraj"},
        schema=SAMPLE_SCHEMA,
        metadata={"topic": "users"},
    )
    payload.validate_schema()

    encoded = payload.to_avro_bytes()
    decoded = AvroPayload.from_avro_bytes(encoded, SAMPLE_SCHEMA, metadata={"topic": "users"})

    assert decoded.data == {"id": 1, "name": "Abhiraj"}
    assert decoded.metadata == {"topic": "users"}


def test_avro_payload_fastavro_rejects_invalid_record() -> None:
    bad = AvroPayload(data={"id": "not-an-int", "name": "Abhiraj"}, schema=SAMPLE_SCHEMA)

    with pytest.raises(AvroSchemaValidationError):
        bad.validate_schema()

    with pytest.raises(AvroSchemaValidationError):
        bad.to_avro_bytes()


def test_avro_payload_from_avro_bytes_rejects_non_record_schema() -> None:
    with pytest.raises(ValueError, match="decode to a record object"):
        AvroPayload.from_avro_bytes(b"\x02", {"type": "int"})


def test_avro_payload_to_avro_bytes_requires_schema() -> None:
    no_schema = AvroPayload(data={"id": 1})

    with pytest.raises(ValueError, match="without a schema"):
        no_schema.to_avro_bytes()
