"""The fields of one HoneyDB sensor-data event, as returned by the real API.

date_time has no timezone marker; it is treated as UTC. remote_host is the
attacker's IP. data is the hex-encoded payload and data_hash its hash.
"""

from __future__ import annotations

from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

HONEYDB_SCHEMA = StructType(
    [
        StructField("date_time", StringType(), True),
        StructField("date", StringType(), True),
        StructField("time", StringType(), True),
        StructField("millisecond", IntegerType(), True),
        StructField("session", StringType(), True),
        StructField("protocol", StringType(), True),
        StructField("event", StringType(), True),
        StructField("service", StringType(), True),
        StructField("remote_host", StringType(), True),
        StructField("data", StringType(), True),
        StructField("bytes", LongType(), True),
        StructField("data_hash", StringType(), True),
    ]
)
