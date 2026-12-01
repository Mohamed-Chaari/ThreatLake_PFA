"""ml.features.build_ip_features: one row per IP, hand-counted."""

from threatlake.ml.features import FEATURE_COLUMNS, build_ip_features
from tests.unit.silver_fixture_helpers import build_silver_df, silver_row


def test_one_row_per_ip_with_hand_counted_features(spark):
    silver = build_silver_df(
        spark,
        silver_row(event_id="1", src_ip="1.1.1.1", source_event_type="SSH.CONNECT"),
        silver_row(event_id="2", src_ip="1.1.1.1", source_event_type="SSH.RX"),
        silver_row(event_id="3", src_ip="1.1.1.1", source_event_type="HTTP.RX"),
        silver_row(event_id="4", src_ip="2.2.2.2", source_event_type="SSH.CONNECT"),
    )
    features = {row["src_ip"]: row for row in build_ip_features(silver).collect()}

    assert set(features) == {"1.1.1.1", "2.2.2.2"}
    assert features["1.1.1.1"]["total_events"] == 3
    assert features["1.1.1.1"]["distinct_services"] == 2  # SSH twice counts once
    assert features["2.2.2.2"]["total_events"] == 1
    assert features["2.2.2.2"]["distinct_services"] == 1


def test_rows_without_src_ip_are_dropped(spark):
    silver = build_silver_df(spark, silver_row(event_id="1", src_ip=None), silver_row(event_id="2"))
    features = build_ip_features(silver)
    assert features.count() == 1
    assert set(FEATURE_COLUMNS) <= set(features.columns)
