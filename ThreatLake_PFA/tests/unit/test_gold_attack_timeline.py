"""transform.gold.attack_timeline: hand-counted hourly buckets."""

from datetime import UTC, datetime

from threatlake.transform.gold.attack_timeline import build_attack_timeline
from tests.unit.silver_fixture_helpers import build_silver_df, silver_row


def at(hour, minute):
    return datetime(2026, 8, 2, hour, minute, tzinfo=UTC)


def test_events_are_counted_per_hour_and_category(spark):
    silver = build_silver_df(
        spark,
        silver_row(event_id="1", src_ip="1.1.1.1", event_time=at(8, 3)),
        silver_row(event_id="2", src_ip="2.2.2.2", event_time=at(8, 47)),  # same hour as 1
        silver_row(event_id="3", src_ip="1.1.1.1", event_time=at(9, 5)),
        silver_row(event_id="4", src_ip="1.1.1.1", event_time=at(9, 6), attack_category="service_probe"),
        silver_row(event_id="5", event_time=None),  # no time: dropped
    )
    buckets = {(r["hour"].hour, r["attack_category"]): r for r in build_attack_timeline(silver).collect()}

    assert set(buckets) == {(8, "connection"), (9, "connection"), (9, "service_probe")}
    assert buckets[(8, "connection")]["event_count"] == 2
    assert buckets[(8, "connection")]["distinct_src_ips"] == 2
    assert buckets[(9, "connection")]["event_count"] == 1
