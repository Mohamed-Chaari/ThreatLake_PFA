"""Shared read helpers used by more than one router - kept out of any
single router so "what counts as an alert" and "how to handle a gold
table that hasn't been built yet" can't drift between endpoints that both
need them.

GOLD TABLES CAN LEGITIMATELY NOT EXIST YET: the gold tables and
``ml_scores`` only exist after ``run_pipeline.py`` has completed at least
one full run. Every gold-backed read here treats "table not found" as "no
data yet" (returns ``None``), not as a fault - routers turn that into an
empty response, never a 500.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from threatlake.common.paths import gold_path

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

    from threatlake.common.config import Settings

__all__ = ["read_gold_table"]

def read_gold_table(spark: SparkSession, table: str, settings: Settings) -> DataFrame | None:
    """Read a gold Delta table, or None if it hasn't been built yet."""
    try:
        return spark.read.format("delta").load(gold_path(table, settings))
    except Exception:
        return None
