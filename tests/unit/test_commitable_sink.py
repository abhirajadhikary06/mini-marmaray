"""Unit tests for CommitableSink and ParquetDataFrameSink."""

from collections.abc import Iterator
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from mini_marmaray.common.configuration.configuration import Configuration
from mini_marmaray.common.sinks.commitable_sink import ParquetDataFrameSink
from mini_marmaray.utilities.spark_utils import get_spark_session


@pytest.fixture(scope="module")
def spark() -> Iterator[SparkSession]:
    cfg = Configuration({"spark.app.name": "mini-marmaray-sink", "spark.master": "local[1]"})
    session = get_spark_session(cfg)
    yield session
    session.stop()


def test_staged_write_and_commit(spark: SparkSession, tmp_path: Path) -> None:
    out_dir = tmp_path / "orders_parquet"
    sink = ParquetDataFrameSink(out_dir)

    df = spark.createDataFrame([(1, "paid"), (2, "pending")], ["id", "status"])

    sink.prepare()
    sink.write(df)
    result = sink.commit()

    assert result.committed is True
    assert result.records_written == 2
    assert out_dir.exists()

    read_back = spark.read.parquet(str(out_dir))
    assert read_back.count() == 2


def test_abort_cleans_staging(spark: SparkSession, tmp_path: Path) -> None:
    out_dir = tmp_path / "orders_aborted"
    sink = ParquetDataFrameSink(out_dir)

    df = spark.createDataFrame([(1, "paid")], ["id", "status"])
    sink.prepare()
    sink.write(df)
    sink.abort()

    assert not out_dir.exists()
    assert not (tmp_path / ".staging_orders_aborted").exists()


def test_prepare_uses_clean_unique_staging_ignoring_stale_files(
    spark: SparkSession, tmp_path: Path
) -> None:
    out_dir = tmp_path / "orders_stale"
    stale_dir = tmp_path / ".staging_orders_stale"
    stale_dir.mkdir(parents=True, exist_ok=True)
    (stale_dir / "stale.txt").write_text("old junk", encoding="utf-8")

    sink = ParquetDataFrameSink(out_dir)
    df = spark.createDataFrame([(10, "new")], ["id", "status"])

    sink.prepare()
    sink.write(df)
    result = sink.commit()

    assert result.committed is True
    assert not (out_dir / "stale.txt").exists()
    read_back = spark.read.parquet(str(out_dir))
    assert read_back.count() == 1


def test_commit_preserves_old_output_on_promotion_failure(
    spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    out_dir = tmp_path / "orders_safe"
    sink = ParquetDataFrameSink(out_dir)

    initial_df = spark.createDataFrame([(1, "original")], ["id", "status"])
    sink.prepare()
    sink.write(initial_df)
    assert sink.commit().committed is True

    new_df = spark.createDataFrame([(2, "replacement")], ["id", "status"])
    sink.prepare()
    sink.write(new_df)

    original_replace = Path.replace

    def fail_promotion(self: Path, target: Path) -> Path:
        if self == sink._staging_dir and target == out_dir:
            raise OSError("Simulated promotion failure")
        return original_replace(self, target)

    monkeypatch.setattr(Path, "replace", fail_promotion)

    with pytest.raises(OSError, match="Simulated promotion failure"):
        sink.commit()

    # Old valid output must still be intact
    assert out_dir.exists()
    read_back = spark.read.parquet(str(out_dir))
    rows = read_back.collect()
    assert len(rows) == 1
    assert rows[0]["id"] == 1
    assert rows[0]["status"] == "original"
