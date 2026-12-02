"""ml.features.build_ip_features: one row per IP, every feature hand-counted.

IP 1.1.1.1, 4 events:
  08:00 SSH.CONNECT  connection     session s1
  08:10 SSH.RX       service_probe  session s1
  08:20 HTTP.RX      service_probe  session s2
  10:05 SSH.CONNECT  connection     session s3
  -> total_events=4, distinct_services=2 (SSH, HTTP), distinct_sessions=3,
     active_hours=2 (08:00 and 10:00), connect_ratio=2/4=0.5
"""

from datetime import UTC, datetime

from threatlake.ml.features import FEATURE_COLUMNS, build_ip_features
from tests.unit.silver_fixture_helpers import build_silver_df, silver_row


def at(hour, minute):
    return datetime(2026, 8, 2, hour, minute, tzinfo=UTC)


def test_one_row_per_ip_with_hand_counted_features(spark):
    silver = build_silver_df(
        spark,
        silver_row(event_id="1", src_ip="1.1.1.1", source_event_type="SSH.CONNECT", attack_category="connection", session_id="s1", event_time=at(8, 0)),
        silver_row(event_id="2", src_ip="1.1.1.1", source_event_type="SSH.RX", attack_category="service_probe", session_id="s1", event_time=at(8, 10)),
        silver_row(event_id="3", src_ip="1.1.1.1", source_event_type="HTTP.RX", attack_category="service_probe", session_id="s2", event_time=at(8, 20)),
        silver_row(event_id="4", src_ip="1.1.1.1", source_event_type="SSH.CONNECT", attack_category="connection", session_id="s3", event_time=at(10, 5)),
        silver_row(event_id="5", src_ip="2.2.2.2"),
    )
    features = {row["src_ip"]: row for row in build_ip_features(silver).collect()}

    assert set(features) == {"1.1.1.1", "2.2.2.2"}
    ip = features["1.1.1.1"]
    assert ip["total_events"] == 4
    assert ip["distinct_services"] == 2  # SSH twice counts once
    assert ip["distinct_sessions"] == 3
    assert ip["active_hours"] == 2
    assert ip["connect_ratio"] == 0.5
    assert features["2.2.2.2"]["connect_ratio"] == 1.0  # its only event is a connection


def test_rows_without_src_ip_are_dropped(spark):
    silver = build_silver_df(spark, silver_row(event_id="1", src_ip=None), silver_row(event_id="2"))
    features = build_ip_features(silver)
    assert features.count() == 1
    assert set(FEATURE_COLUMNS) <= set(features.columns)
