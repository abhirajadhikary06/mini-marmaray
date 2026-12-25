"""Unit tests for FileSource and FileSink connectors."""

from pathlib import Path

import pytest

from mini_marmaray.common.connectors import FileSink, FileSource
from mini_marmaray.common.data.avro_payload import AvroPayload


def test_jsonl_sink_and_source_roundtrip_with_offset(tmp_path: Path) -> None:
    path = tmp_path / "events.jsonl"
    records = [
        {"id": 1, "name": "alpha"},
        {"id": 2, "name": "beta"},
        {"id": 3, "name": "gamma"},
    ]

    FileSink(path, file_format="jsonl").write(records)
    assert not path.with_suffix(".jsonl.tmp").exists()

    all_rows = FileSource(path, file_format="jsonl").read()
    assert all_rows == records

    sliced_rows = FileSource(path, file_format="jsonl", offset=1, limit=1).read()
    assert sliced_rows == [{"id": 2, "name": "beta"}]


def test_csv_sink_and_source_roundtrip(tmp_path: Path) -> None:
    path = tmp_path / "events.csv"
    records = [{"id": "1", "name": "alpha"}, {"id": "2", "name": "beta"}]

    FileSink(path, file_format="csv").write(records)
    loaded = FileSource(path, file_format="csv").read()
    assert loaded == records


def test_file_connector_supports_avro_payload_contract(tmp_path: Path) -> None:
    path = tmp_path / "events.jsonl"
    payloads = [AvroPayload(data={"id": 1, "name": "alpha"})]

    FileSink(path).write(iter(payloads))

    assert FileSource(path).get_data() == payloads


def test_file_source_missing_file_raises(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        FileSource(tmp_path / "missing.jsonl").read()

def test_file_source_jsonl_offset_and_limit_ignore_blank_lines(tmp_path: Path) -> None:
    path = tmp_path / "with_blanks.jsonl"
    path.write_text(
        "\n"
        '{"id": 1}\n'
        "   \n"
        '{"id": 2}\n'
        "\n"
        '{"id": 3}\n'
        '{"id": 4}\n',
        encoding="utf-8",
    )

    records = FileSource(path, file_format="jsonl", offset=1, limit=2).read()
    assert records == [{"id": 2}, {"id": 3}]

def test_file_source_iter_records_and_chunks(tmp_path: Path) -> None:
    file_path = tmp_path / "stream.jsonl"
    file_path.write_text(
        "\n".join(f'{{"id": {i}}}' for i in range(5)) + "\n",
        encoding="utf-8",
    )

    source = FileSource(file_path, file_format="jsonl")

    stream = source.iter_records()
    assert next(stream) == {"id": 0}
    assert list(stream) == [{"id": 1}, {"id": 2}, {"id": 3}, {"id": 4}]

    chunks = list(source.iter_chunks(chunk_size=2))
    assert chunks == [
        [{"id": 0}, {"id": 1}],
        [{"id": 2}, {"id": 3}],
        [{"id": 4}],
    ]

    with pytest.raises(ValueError, match="chunk_size must be positive"):
        list(source.iter_chunks(chunk_size=0))
        