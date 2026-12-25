"""PySpark adapter for the Hudi connector protocol."""

from __future__ import annotations

from typing import Any

from mini_marmaray.common.connectors.hudi_connector import HudiClientProtocol


class SparkHudiClientAdapter(HudiClientProtocol):
    """Adapt a configured SparkSession to ``HudiClientProtocol``.

    A Spark-compatible Hudi bundle must already be available to the session.
    """

    def __init__(self, spark: Any) -> None:
        self._spark = spark

    def read_table(
        self,
        table_path: str,
        query_type: str = "snapshot",
        begin_instant: str | None = None,
    ) -> list[dict[str, Any]]:
        reader = self._spark.read.format("hudi").option(
            "hoodie.datasource.query.type",
            query_type,
        )
        if begin_instant is not None:
            reader = reader.option("hoodie.datasource.read.begin.instanttime", begin_instant)
        dataframe = reader.load(table_path)
        return [row.asDict(recursive=True) for row in dataframe.collect()]

    def write_records(
        self,
        table_path: str,
        records: list[dict[str, Any]],
        options: dict[str, str],
    ) -> None:
        (
            self._spark.createDataFrame(records)
            .write.format("hudi")
            .options(**options)
            .mode("append")
            .save(table_path)
        )
