"""Gold attacker_profiles: one row per attacker IP - its activity and its
location. Rebuilt from all of silver on every run (overwrite)."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from threatlake.common.config import Settings
from threatlake.common.paths import silver_path
from threatlake.enrichment.geo import GeoEnricher, enrich_geo
from threatlake.enrichment.reputation import add_known_bad
from threatlake.transform.gold.writer import write_gold_table


def build_attacker_profiles(
    silver: DataFrame, spark: SparkSession, geo: GeoEnricher, bad_hosts: list[dict] | None = None
) -> DataFrame:
    """Aggregate silver per src_ip, then add location, organization (ASN) and known_bad."""
    # source_event_type is "<service>.<event>", e.g. "SSH.CONNECT".
    service = F.split("source_event_type", r"\.").getItem(0)
    profiles = (
        silver.filter(F.col("src_ip").isNotNull())
        .groupBy("src_ip")
        .agg(
            F.min("event_time").alias("first_seen"),
            F.max("event_time").alias("last_seen"),
            F.count("*").alias("total_events"),
            F.countDistinct(service).alias("distinct_services"),
            F.sort_array(F.collect_set("attack_category")).alias("attack_categories"),
        )
    )
    return add_known_bad(enrich_geo(profiles, spark, geo), spark, bad_hosts)


def write_attacker_profiles(
    spark: SparkSession, geo: GeoEnricher, bad_hosts: list[dict] | None = None, settings: Settings | None = None
) -> DataFrame:
    silver = spark.read.format("delta").load(silver_path("events", settings))
    profiles = build_attacker_profiles(silver, spark, geo, bad_hosts)
    write_gold_table(profiles, "attacker_profiles", settings)
    return profiles
