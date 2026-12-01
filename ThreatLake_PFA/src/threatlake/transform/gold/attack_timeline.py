"""Gold attack_timeline: events per hour (UTC) and attack category."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from threatlake.common.config import Settings
from threatlake.common.paths import silver_path
from threatlake.transform.gold.writer import write_gold_table


def build_attack_timeline(silver: DataFrame) -> DataFrame:
    return (
        silver.filter(F.col("event_time").isNotNull())
        .groupBy(F.date_trunc("hour", "event_time").alias("hour"), "attack_category")
        .agg(F.count("*").alias("event_count"), F.countDistinct("src_ip").alias("distinct_src_ips"))
    )


def write_attack_timeline(spark: SparkSession, settings: Settings | None = None) -> DataFrame:
    silver = spark.read.format("delta").load(silver_path("events", settings))
    timeline = build_attack_timeline(silver)
    write_gold_table(timeline, "attack_timeline", settings)
    return timeline
