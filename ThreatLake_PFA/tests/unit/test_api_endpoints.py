"""The 2 API endpoints, reading real Delta tables written by Spark."""

import pytest
from fastapi.testclient import TestClient

from threatlake.api.app import app
from threatlake.common.paths import gold_path
from threatlake.enrichment.geo import GeoEnricher
from threatlake.ml.detect import ALERTS_SCHEMA
from threatlake.transform.gold.attacker_profiles import write_attacker_profiles
from tests.conftest import GEOIP_ASN_TEST_DB, GEOIP_CITY_TEST_DB
from tests.unit.silver_fixture_helpers import silver_row, write_silver_fixture

ALERT_ROWS = [
    {"src_ip": "9.9.9.9", "total_events": 28, "distinct_services": 3, "distinct_sessions": 9,
     "active_hours": 1, "connect_ratio": 0.3, "anomaly_score": -0.12, "alert_source": "both", "known_bad": True},
    {"src_ip": "8.8.8.8", "total_events": 610, "distinct_services": 1, "distinct_sessions": 200,
     "active_hours": 20, "connect_ratio": 0.5, "anomaly_score": -0.23, "alert_source": "ml", "known_bad": False},
]


@pytest.fixture
def client(tmp_lakehouse, monkeypatch):
    """A test client whose gold tables live in the temp lakehouse."""
    monkeypatch.setattr("threatlake.common.paths.get_settings", lambda: tmp_lakehouse)
    return TestClient(app)


def test_endpoints_are_empty_before_any_pipeline_run(client):
    for url in ("/alerts", "/attacker_profiles"):
        assert client.get(url).json() == {"total": 0, "limit": 100, "offset": 0, "items": []}


def test_alerts_returns_the_alerts_table_most_unusual_first(client, spark, tmp_lakehouse):
    spark.createDataFrame(ALERT_ROWS, schema=ALERTS_SCHEMA).write.format("delta").save(
        gold_path("alerts", tmp_lakehouse)
    )
    body = client.get("/alerts").json()

    assert body["total"] == 2
    assert [item["src_ip"] for item in body["items"]] == ["8.8.8.8", "9.9.9.9"]
    assert body["items"][1] == ALERT_ROWS[0]


def test_alerts_pagination(client, spark, tmp_lakehouse):
    spark.createDataFrame(ALERT_ROWS, schema=ALERTS_SCHEMA).write.format("delta").save(
        gold_path("alerts", tmp_lakehouse)
    )
    body = client.get("/alerts", params={"limit": 1, "offset": 1}).json()
    assert body["total"] == 2
    assert [item["src_ip"] for item in body["items"]] == ["9.9.9.9"]


def test_attacker_profiles_include_location_for_the_map(client, spark, tmp_lakehouse):
    # 81.2.69.142 is London in MaxMind's official test database.
    write_silver_fixture(
        spark,
        tmp_lakehouse,
        silver_row(event_id="1", src_ip="81.2.69.142"),
        silver_row(event_id="2", src_ip="81.2.69.142", source_event_type="HTTP.RX"),
        silver_row(event_id="3", src_ip="203.0.113.99"),
    )
    with GeoEnricher(GEOIP_CITY_TEST_DB, GEOIP_ASN_TEST_DB) as geo:
        write_attacker_profiles(spark, geo, settings=tmp_lakehouse)

    body = client.get("/attacker_profiles").json()
    london, unknown = body["items"]  # busiest first

    assert london["src_ip"] == "81.2.69.142"
    assert london["total_events"] == 2
    assert london["distinct_services"] == 2
    assert london["country"] == "GB"
    assert london["latitude"] == pytest.approx(51.5142)
    assert london["longitude"] == pytest.approx(-0.0931)
    assert unknown["latitude"] is None  # unresolvable IPs still appear, without a location


def test_limit_allows_every_ip_of_a_week_in_one_page(client):
    # 7 days of real data had 1,516 IPs; the dashboard loads them in one request.
    assert client.get("/attacker_profiles", params={"limit": 5000}).status_code == 200
    assert client.get("/attacker_profiles", params={"limit": 20_000}).status_code == 422
