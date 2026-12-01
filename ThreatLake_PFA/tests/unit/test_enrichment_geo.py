"""enrichment.geo against MaxMind's official test databases.

Known entries: 81.2.69.142 is London (GB); 1.0.0.1 is AS15169 Google Inc."""

import pytest

from threatlake.enrichment.geo import GeoEnricher, enrich_geo
from tests.conftest import GEOIP_ASN_TEST_DB, GEOIP_CITY_TEST_DB


@pytest.fixture
def geo():
    with GeoEnricher(GEOIP_CITY_TEST_DB, GEOIP_ASN_TEST_DB) as enricher:
        yield enricher


def test_missing_database_file_raises(tmp_path):
    with pytest.raises(FileNotFoundError, match="nope.mmdb"):
        GeoEnricher(tmp_path / "nope.mmdb", GEOIP_ASN_TEST_DB)


def test_known_ip_resolves_to_city_and_asn(geo):
    london = geo.lookup("81.2.69.142")
    assert (london.country, london.city) == ("GB", "London")
    assert london.latitude == pytest.approx(51.5142)
    assert geo.lookup("1.0.0.1").asn_org == "Google Inc."


def test_unknown_ip_gives_empty_fields(geo):
    info = geo.lookup("203.0.113.99")
    assert (info.country, info.latitude, info.asn) == (None, None, None)


def test_enrich_geo_adds_location_columns_without_dropping_rows(spark, geo):
    df = spark.createDataFrame([("81.2.69.142",), ("203.0.113.99",)], ["src_ip"])
    rows = {r["src_ip"]: r for r in enrich_geo(df, spark, geo).collect()}

    assert len(rows) == 2
    assert rows["81.2.69.142"]["country"] == "GB"
    assert rows["203.0.113.99"]["country"] is None
