"""Per-attacker features for the two detectors: one row per source IP,
built with a single groupBy over the silver events table."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# The columns IsolationForest trains on, in this order.
FEATURE_COLUMNS = ["total_events", "distinct_services"]


def build_ip_features(silver: DataFrame) -> DataFrame:
    """One row per src_ip: src_ip, total_events, distinct_services."""
    # source_event_type is "<service>.<event>", e.g. "SSH.CONNECT".
    service = F.split("source_event_type", r"\.").getItem(0)
    return (
        silver.filter(F.col("src_ip").isNotNull())
        .groupBy("src_ip")
        .agg(
            F.count("*").alias("total_events"),
            F.countDistinct(service).alias("distinct_services"),
        )
    )
