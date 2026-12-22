"""Unit tests for DataConverter and DictToAvroPayloadConverter."""

import pytest

from mini_marmaray.common.converters.data_converter import (
    DictToAvroPayloadConverter,
)
from mini_marmaray.common.data.avro_payload import AvroPayload
from mini_marmaray.common.exceptions import DataConversionError


def test_dict_to_avro_payload_converter() -> None:
    schema = {
        "type": "record",
        "name": "Order",
        "fields": [{"name": "order_id", "type": "int"}],
    }
    converter = DictToAvroPayloadConverter(schema=schema)

    raw = {"order_id": 42}
    payload = converter.convert(raw)

    assert isinstance(payload, AvroPayload)
    assert payload.get_field("order_id") == 42
    assert payload.schema == schema

    # Ensure mutating the input dict does not mutate the payload
    raw["order_id"] = 99
    assert payload.get_field("order_id") == 42


def test_dict_to_avro_payload_converter_invalid_input() -> None:
    converter = DictToAvroPayloadConverter()

    with pytest.raises(DataConversionError, match="Expected dict record"):
        converter.convert("not-a-dict")  # type: ignore[arg-type]
