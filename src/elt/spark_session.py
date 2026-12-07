from __future__ import annotations
import os
from pyspark.sql import SparkSession


def get_spark(app_name: str = "retail-elt") -> SparkSession:
    """Local-mode Spark with explicit settings so behaviour does not depend on version defaults."""
    return (
        SparkSession.builder.master(os.getenv("SPARK_MASTER", "local[*]")).appName(app_name)
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "3g"))
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "8"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
