"""Build small silver tables by hand for the gold and ML tests."""

from datetime import UTC, date, datetime

from threatlake.common.paths import silver_path
from threatlake.transform.silver.schema import SILVER_SCHEMA


def silver_row(**overrides):
    """One silver row with sensible defaults; pass any column to override it."""
    row = {
        "event_id": "e1",
        "event_time": datetime(2026, 8, 2, 10, 0, tzinfo=UTC),
        "ingest_date": date(2026, 8, 2),
        "source_type": "honeydb",
        "source_event_type": "SSH.CONNECT",
        "src_ip": "203.0.113.42",
        "protocol": "tcp",
        "attack_category": "connection",
        "severity": 1,
        "session_id": "s1",
        "payload_hash": None,
        "raw_ref": "honeydb:e1",
    }
    row.update(overrides)
    return row


def build_silver_df(spark, *rows):
    return spark.createDataFrame(list(rows), schema=SILVER_SCHEMA)


def write_silver_fixture(spark, settings, *rows):
    """Save rows as the silver table, for functions that read silver from disk."""
    build_silver_df(spark, *rows).write.format("delta").mode("overwrite").save(silver_path("events", settings))
