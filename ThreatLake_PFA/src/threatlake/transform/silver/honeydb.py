"""Silver: map bronze HoneyDB rows to the silver events table.

HoneyDB has no severity of its own, so a simple, documented split is used:
a CONNECT is a "connection" (severity 1), anything else is a "service_probe" (severity 2).
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from threatlake.common.config import Settings
from threatlake.common.paths import bronze_path, silver_path
from threatlake.transform.silver.schema import SILVER_SCHEMA


def map_honeydb(bronze: DataFrame) -> DataFrame:
    """One silver row per distinct HoneyDB event."""
    event = F.col("honeydb")
    is_connect = event["event"] == "CONNECT"

    silver = bronze.select(
        F.sha2(F.concat_ws(":", "source_type", "_record_hash"), 256).alias("event_id"),
        F.to_timestamp(event["date_time"], "yyyy-MM-dd HH:mm:ss.SSS").alias("event_time"),
        "ingest_date",
        "source_type",
        F.concat(event["service"], F.lit("."), event["event"]).alias("source_event_type"),
        event["remote_host"].alias("src_ip"),
        F.lower(event["protocol"]).alias("protocol"),
        F.when(is_connect, "connection").otherwise("service_probe").alias("attack_category"),
        F.when(is_connect, 1).otherwise(2).alias("severity"),
        event["session"].alias("session_id"),
        event["data_hash"].alias("payload_hash"),
        F.concat_ws(":", "source_type", "_record_hash").alias("raw_ref"),
    )
    # Bronze only appends, so a day fetched twice is in it twice. Identical
    # events share an event_id, so keeping one row per id removes the copies.
    return silver.dropDuplicates(["event_id"]).select(
        [F.col(f.name).cast(f.dataType) for f in SILVER_SCHEMA]
    )


def write_silver(spark: SparkSession, settings: Settings | None = None) -> DataFrame:
    """Rebuild silver from all of bronze (overwrite, so re-runs never duplicate)."""
    bronze = spark.read.format("delta").load(bronze_path("honeydb", settings))
    silver = map_honeydb(bronze)
    silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        silver_path("events", settings)
    )
    return silver
