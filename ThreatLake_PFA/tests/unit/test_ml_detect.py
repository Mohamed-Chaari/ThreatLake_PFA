"""ml.detect: alert_source labels, and the alerts table built from silver."""

import pytest

from threatlake.common.paths import gold_path
from threatlake.ml.detect import alert_source, run_detection
from tests.unit.silver_fixture_helpers import silver_row, write_silver_fixture


@pytest.mark.parametrize(
    ("ml", "rule", "expected"),
    [(True, True, "both"), (True, False, "ml"), (False, True, "rule"), (False, False, None)],
)
def test_alert_source(ml, rule, expected):
    assert alert_source(ml, rule) == expected


def _silver_rows():
    """30 ordinary IPs with one SSH event each, plus one IP hitting 3 services."""
    rows = [silver_row(event_id=f"bg{i}", src_ip=f"10.0.0.{i}") for i in range(30)]
    rows += [
        silver_row(event_id=f"scan{i}", src_ip="9.9.9.9", source_event_type=f"{service}.CONNECT")
        for i, service in enumerate(["SSH", "HTTP", "PostgreSQL"])
    ]
    return rows


def test_run_detection_writes_one_alert_row_per_flagged_ip(spark, tmp_lakehouse):
    write_silver_fixture(spark, tmp_lakehouse, *_silver_rows())

    alerts = run_detection(spark, settings=tmp_lakehouse)

    scanner = alerts[alerts["src_ip"] == "9.9.9.9"].iloc[0]
    assert scanner["alert_source"] in ("rule", "both")  # the rule must fire
    assert scanner["distinct_services"] == 3
    assert alerts["src_ip"].is_unique
    assert alerts["alert_source"].notna().all()  # only flagged IPs are kept

    table = spark.read.format("delta").load(gold_path("alerts", tmp_lakehouse))
    assert table.count() == len(alerts)


def test_run_detection_overwrites_on_rerun(spark, tmp_lakehouse):
    write_silver_fixture(spark, tmp_lakehouse, *_silver_rows())
    run_detection(spark, settings=tmp_lakehouse)
    second = run_detection(spark, settings=tmp_lakehouse)

    table = spark.read.format("delta").load(gold_path("alerts", tmp_lakehouse))
    assert table.count() == len(second)
