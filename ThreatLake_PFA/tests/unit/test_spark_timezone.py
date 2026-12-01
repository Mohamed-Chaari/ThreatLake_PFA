"""threatlake.common.spark runs in UTC end to end: a timestamp parsed by
Spark SQL comes back to Python unshifted (see that module's docstring)."""

from __future__ import annotations

from datetime import datetime
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


def test_collected_timestamp_is_not_shifted(spark: SparkSession) -> None:
    row = spark.sql("SELECT timestamp'1970-01-01 00:00:01' AS ts").first()
    assert row["ts"] == datetime(1970, 1, 1, 0, 0, 1)  # noqa: DTZ001 - naive UTC wall clock
