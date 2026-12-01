"""common.spark runs in UTC: a timestamp comes back to Python unshifted."""

from datetime import datetime


def test_collected_timestamp_is_not_shifted(spark):
    row = spark.sql("SELECT timestamp'1970-01-01 00:00:01' AS ts").first()
    assert row["ts"] == datetime(1970, 1, 1, 0, 0, 1)
