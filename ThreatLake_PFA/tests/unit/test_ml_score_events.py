"""threatlake.ml.score_events: combines the trained IsolationForest with
threatlake.ml.rules.service_scan_rule into one is_anomaly flag, attributed
via alert_source. Also checks that re-running overwrites rather than duplicates."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from threatlake.common.paths import gold_path
from threatlake.ml.score_events import score_silver_events, write_scored_events
from threatlake.ml.train_anomaly import train_anomaly
from tests.unit.silver_fixture_helpers import silver_row, write_silver_fixture

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

    from threatlake.common.config import Settings

_BASE = datetime(2026, 8, 2, 10, 0, 0, tzinfo=UTC)
_SCANNER_IP = "9.9.9.9"
_SCANNED_SERVICES = ["SSH", "HTTP", "PostgreSQL"]


def _fixture_rows() -> list[dict[str, object]]:
    """Ordinary background traffic on many src_ips, plus one src_ip that
    touches three services within seconds (like the real 66.240.246.222) -
    the service-scan rule must fire for it regardless of what
    IsolationForest decides.
    """
    rows = [
        silver_row(event_id=f"bg{i}", src_ip=f"10.0.0.{i}", event_time=_BASE + timedelta(seconds=i))
        for i in range(20)
    ]
    rows += [
        silver_row(
            event_id=f"scan{i}",
            src_ip=_SCANNER_IP,
            source_event_type=f"{service}.CONNECT",
            event_time=_BASE + timedelta(seconds=i * 2),
        )
        for i, service in enumerate(_SCANNED_SERVICES)
    ]
    return rows


def test_score_events_flags_the_service_scanner_via_the_rule(
    spark: SparkSession, tmp_lakehouse: Settings
) -> None:
    write_silver_fixture(spark, tmp_lakehouse, *_fixture_rows())
    train_anomaly(spark, tmp_lakehouse, contamination=0.05)

    scored, result = score_silver_events(spark, tmp_lakehouse)
    assert result.n_scored == len(_fixture_rows())

    rows = {r["event_id"]: r for r in scored.collect()}
    # The first scan event has only one service in its window (normal);
    # from the second one on, the window holds 2+ services and the rule fires.
    assert rows["scan0"]["alert_source"] in (None, "ml")
    for event_id in ("scan1", "scan2"):
        assert rows[event_id]["is_anomaly"] is True
        assert rows[event_id]["alert_source"] in ("rule", "both")
    # Background traffic (one service per IP) never triggers the rule.
    assert all(r["alert_source"] in (None, "ml") for k, r in rows.items() if k.startswith("bg"))


def test_write_scored_events_rerun_overwrites_instead_of_duplicating(
    spark: SparkSession, tmp_lakehouse: Settings
) -> None:
    write_silver_fixture(spark, tmp_lakehouse, *_fixture_rows())
    train_anomaly(spark, tmp_lakehouse, contamination=0.05)

    write_scored_events(spark, tmp_lakehouse)
    second = write_scored_events(spark, tmp_lakehouse)

    ml_scores = spark.read.format("delta").load(gold_path("ml_scores", tmp_lakehouse))
    assert ml_scores.count() == second.n_scored == len(_fixture_rows())
