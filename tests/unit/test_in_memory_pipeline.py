"""End-to-end unit test for InMemorySource -> DataConverter -> InMemorySink."""

from mini_marmaray.common.sinks.in_memory_sink import InMemorySink
from mini_marmaray.common.sources.in_memory_source import InMemorySource


def test_in_memory_source_to_sink_flow() -> None:
    raw_records = [
        {"id": 1, "name": "Alice"},
        {"id": 2, "name": "Bob"},
    ]

    source = InMemorySource(raw_records)
    sink = InMemorySink()

    sink.write(source.get_data())

    assert len(sink.records) == 2
    assert sink.records[0].get_field("name") == "Alice"
    assert sink.records[1].get_field("id") == 2
