"""Unit tests for ISource and ISink interfaces."""

from mini_marmaray.common.data.avro_payload import AvroPayload
from mini_marmaray.common.sinks.sink import ISink
from mini_marmaray.common.sources.source import ISource


def test_source_and_sink_interfaces() -> None:
    class DummySource(ISource):
        def get_data(self) -> list[AvroPayload]:
            return [AvroPayload(data={"id": 1})]

    class DummySink(ISink):
        def __init__(self) -> None:
            self.received: list[AvroPayload] = []

        def write(self, data: object) -> None:
            self.received.extend(data)  # type: ignore[arg-type]

    source = DummySource()
    sink = DummySink()
    sink.write(source.get_data())

    assert len(sink.received) == 1
    assert sink.received[0].get_field("id") == 1
