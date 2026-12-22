"""SparkSession helper utilities for mini-marmaray."""

from __future__ import annotations

from pyspark.sql import SparkSession

from mini_marmaray.common.configuration.configuration import Configuration


def get_spark_session(config: Configuration | None = None) -> SparkSession:
    """Create or retrieve a configured SparkSession."""
    app_name = config.get_property("spark.app.name", "mini-marmaray") if config else "mini-marmaray"
    master = config.get_property("spark.master", "local[*]") if config else "local[*]"

    return (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
