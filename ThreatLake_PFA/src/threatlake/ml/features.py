"""Per-attacker features for the two detectors: one row per source IP,
built with a single groupBy over the silver events table."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# The columns IsolationForest trains on, in this order.
FEATURE_COLUMNS = ["total_events", "distinct_services", "distinct_sessions", "active_hours", "connect_ratio"]


def build_ip_features(silver: DataFrame) -> DataFrame:
    """One row per src_ip with every column in FEATURE_COLUMNS."""
    # source_event_type is "<service>.<event>", e.g. "SSH.CONNECT".
    service = F.split("source_event_type", r"\.").getItem(0)
    is_connect = (F.col("attack_category") == "connection").cast("double")
    return (
        silver.filter(F.col("src_ip").isNotNull())
        .groupBy("src_ip")
        .agg(
            # Volume: how hard this IP hammers the honeypots.
            F.count("*").alias("total_events"),
            # Breadth: probing several services (SSH, HTTP, ...) looks like a scanner.
            F.countDistinct(service).alias("distinct_services"),
            # Separate connections: many short sessions vs one long conversation.
            F.countDistinct("session_id").alias("distinct_sessions"),
            # Persistence: in how many different clock hours (day + hour) it was active.
            F.countDistinct(F.date_trunc("hour", "event_time")).alias("active_hours"),
            # Knock-and-leave: share of events that are bare connections with no payload.
            F.avg(is_connect).alias("connect_ratio"),
        )
    )
