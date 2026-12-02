"""Gold attacker_profiles: hand-counted aggregates plus a real GeoIP lookup.

IP 81.2.69.142 (London in MaxMind's test database):
  08:00 SSH.CONNECT connection | 08:05 SSH.RX service_probe | 08:15 HTTP.RX service_probe
  -> total_events=3, distinct_services=2 (SSH, HTTP), first 08:00, last 08:15
IP 203.0.113.99 (not in the database): one SSH.CONNECT event -> no location.
"""

from datetime import UTC, datetime

import pytest

from threatlake.common.paths import gold_path
from threatlake.enrichment.geo import GeoEnricher
from threatlake.transform.gold.attacker_profiles import build_attacker_profiles, write_attacker_profiles
from tests.conftest import GEOIP_ASN_TEST_DB, GEOIP_CITY_TEST_DB
from tests.unit.silver_fixture_helpers import build_silver_df, silver_row, write_silver_fixture


def _at(minute):
    return datetime(2026, 8, 2, 8, minute, tzinfo=UTC)


SILVER_ROWS = [
    silver_row(event_id="1", src_ip="81.2.69.142", source_event_type="SSH.CONNECT", attack_category="connection", event_time=_at(0)),
    silver_row(event_id="2", src_ip="81.2.69.142", source_event_type="SSH.RX", attack_category="service_probe", event_time=_at(5)),
    silver_row(event_id="3", src_ip="81.2.69.142", source_event_type="HTTP.RX", attack_category="service_probe", event_time=_at(15)),
    silver_row(event_id="4", src_ip="203.0.113.99", source_event_type="SSH.CONNECT", event_time=_at(30)),
    silver_row(event_id="5", src_ip=None),
]


@pytest.fixture
def geo():
    with GeoEnricher(GEOIP_CITY_TEST_DB, GEOIP_ASN_TEST_DB) as enricher:
        yield enricher


def test_one_row_per_ip_with_hand_counted_values(spark, geo):
    profiles = {r["src_ip"]: r for r in build_attacker_profiles(build_silver_df(spark, *SILVER_ROWS), spark, geo).collect()}

    assert set(profiles) == {"81.2.69.142", "203.0.113.99"}  # the row without an IP is dropped
    london = profiles["81.2.69.142"]
    assert london["total_events"] == 3
    assert london["distinct_services"] == 2
    assert london["attack_categories"] == ["connection", "service_probe"]
    assert london["first_seen"] == datetime(2026, 8, 2, 8, 0)
    assert london["last_seen"] == datetime(2026, 8, 2, 8, 15)


def test_location_comes_from_the_geoip_lookup(spark, geo):
    profiles = {r["src_ip"]: r for r in build_attacker_profiles(build_silver_df(spark, *SILVER_ROWS), spark, geo).collect()}

    assert profiles["81.2.69.142"]["country"] == "GB"
    assert profiles["81.2.69.142"]["latitude"] == pytest.approx(51.5142)
    assert profiles["203.0.113.99"]["country"] is None
    assert profiles["203.0.113.99"]["latitude"] is None


def test_rerun_overwrites_instead_of_appending(spark, geo, tmp_lakehouse):
    write_silver_fixture(spark, tmp_lakehouse, *SILVER_ROWS)
    write_attacker_profiles(spark, geo, settings=tmp_lakehouse)
    write_attacker_profiles(spark, geo, settings=tmp_lakehouse)

    table = spark.read.format("delta").load(gold_path("attacker_profiles", tmp_lakehouse))
    assert table.count() == 2


def test_known_bad_comes_from_the_bad_hosts_list(spark, geo):
    silver = build_silver_df(spark, *SILVER_ROWS)
    bad_hosts = [{"remote_host": "81.2.69.142", "count": 5, "last_seen": "2026-12-01"}]

    with_list = {r["src_ip"]: r["known_bad"] for r in build_attacker_profiles(silver, spark, geo, bad_hosts).collect()}
    without_list = {r["src_ip"]: r["known_bad"] for r in build_attacker_profiles(silver, spark, geo, None).collect()}

    assert with_list == {"81.2.69.142": True, "203.0.113.99": False}
    assert without_list == {"81.2.69.142": None, "203.0.113.99": None}


def test_profiles_have_country_and_organization(spark, geo):
    columns = build_attacker_profiles(build_silver_df(spark, *SILVER_ROWS), spark, geo).columns
    assert {"country", "asn_org"} <= set(columns)
