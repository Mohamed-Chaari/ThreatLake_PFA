"""Build the local SparkSession: Delta Lake enabled, everything in UTC.

Why TZ=UTC is set before the JVM starts: ``spark.sql.session.timeZone``
only controls Spark SQL's own timestamp math. When PySpark hands a
timestamp back to Python (``.collect()``), the JVM's *OS default* timezone
is used instead - on a non-UTC laptop that silently shifts every
``event_time`` by the local offset. Setting ``TZ`` before the JVM is
launched makes both sides agree.
"""

from __future__ import annotations

import os
import sys

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from threatlake.common.config import Settings, get_settings


def get_spark(settings: Settings | None = None) -> SparkSession:
    """Return the local Delta-enabled SparkSession (created on first call)."""
    settings = settings or get_settings()

    # Must happen before the JVM starts - see the module docstring.
    os.environ["TZ"] = "UTC"
    # Spark's Python workers must run our venv's interpreter, not whatever
    # python3 is first on PATH (that causes a version-mismatch crash).
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    builder = (
        SparkSession.builder.appName(settings.spark.app_name)
        .master(settings.spark.master)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(settings.spark.shuffle_partitions))
    )
    for key, value in settings.spark.conf.items():
        builder = builder.config(key, value)

    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel(settings.spark.log_level)
    return spark


def stop_spark() -> None:
    """Stop the active session, if there is one."""
    session = SparkSession.getActiveSession()
    if session is not None:
        session.stop()
