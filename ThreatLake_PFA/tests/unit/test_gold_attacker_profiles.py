"""attacker_profiles: hand-computed aggregation math.

Fixture for ip 1.1.1.1, hand-tallied below:
  1. 08:00 SSH.CONNECT   connection
  2. 08:05 SSH.RX        service_probe
  3. 08:10 SSH.RX        service_probe
  4. 08:15 HTTP.RX       service_probe
  -> total_events=4, distinct_services_hit={SSH,HTTP}=2
     attack_categories = [connection, service_probe] (sorted, deduped)
     first_seen=08:00, last_seen=08:15

ip 2.2.2.2: one SSH.CONNECT event.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pytest

from threatlake.common.paths import gold_path
from threatlake.enrichment.geo import GeoEnricher
from threatlake.transform.gold.attacker_profiles import (
    build_attacker_profiles,
    write_attacker_profiles,
)
from tests.conftest import GEOIP_ASN_TEST_DB, GEOIP_CITY_TEST_DB
from tests.unit.silver_fixture_helpers import build_silver_df, silver_row, write_silver_fixture

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

    from threatlake.common.config import Settings


def _fixture_rows() -> list[dict[str, object]]:
    def row(event_id: str, ip: str, event_type: str, category: str, hour: int, minute: int) -> dict[str, object]:
        return silver_row(
            event_id=event_id, src_ip=ip, source_event_type=event_type, attack_category=category,
            event_time=datetime(2026, 8, 2, hour, minute, tzinfo=UTC),
        )

    return [
        row("1", "1.1.1.1", "SSH.CONNECT", "connection", 8, 0),
        row("2", "1.1.1.1", "SSH.RX", "service_probe", 8, 5),
        row("3", "1.1.1.1", "SSH.RX", "service_probe", 8, 10),
        row("4", "1.1.1.1", "HTTP.RX", "service_probe", 8, 15),
        row("5", "2.2.2.2", "SSH.CONNECT", "connection", 9, 0),
    ]


def test_build_attacker_profiles_aggregation(spark: SparkSession) -> None:
    df = build_silver_df(spark, *_fixture_rows())
    profiles = {r["src_ip"]: r for r in build_attacker_profiles(df, spark).collect()}

    ip1 = profiles["1.1.1.1"]
    assert ip1["total_events"] == 4  # noqa: PLR2004
    assert ip1["distinct_services_hit"] == 2  # noqa: PLR2004
    assert ip1["attack_categories"] == ["connection", "service_probe"]
    assert ip1["first_seen"] == datetime(2026, 8, 2, 8, 0)  # noqa: DTZ001
    assert ip1["last_seen"] == datetime(2026, 8, 2, 8, 15)  # noqa: DTZ001

    assert profiles["2.2.2.2"]["total_events"] == 1
    assert profiles["2.2.2.2"]["distinct_services_hit"] == 1

    # No GeoEnricher supplied - geo must still be a PRESENT struct with
    # null fields (never a null struct), so `geo.latitude` is always safe
    # to select downstream regardless of whether enrichment ran.
    assert ip1["geo"]["country"] is None
    assert ip1["geo"]["latitude"] is None


def test_build_attacker_profiles_drops_rows_with_no_src_ip(spark: SparkSession) -> None:
    df = build_silver_df(spark, silver_row(src_ip=None), silver_row(src_ip="3.3.3.3"))
    profiles = build_attacker_profiles(df, spark)
    assert profiles.count() == 1
    assert profiles.first()["src_ip"] == "3.3.3.3"


def test_build_attacker_profiles_with_a_real_geo_enricher(spark: SparkSession) -> None:
    """81.2.69.142 is a known-good MaxMind TEST-database entry (GB/London -
    see tests/unit/test_enrichment_geo.py's own docstring for how that was
    verified) - a real lookup, not a mock.
    """
    df = build_silver_df(
        spark,
        silver_row(event_id="1", src_ip="81.2.69.142", event_time=datetime(2026, 8, 2, 8, 0, tzinfo=UTC)),
        silver_row(event_id="2", src_ip="203.0.113.99", event_time=datetime(2026, 8, 2, 8, 0, tzinfo=UTC)),
    )
    with GeoEnricher(GEOIP_CITY_TEST_DB, GEOIP_ASN_TEST_DB) as enricher:
        profiles = {r["src_ip"]: r for r in build_attacker_profiles(df, spark, enricher).collect()}

    resolved = profiles["81.2.69.142"]["geo"]
    assert resolved["country"] == "GB"
    assert resolved["latitude"] == pytest.approx(51.5142)

    unresolved = profiles["203.0.113.99"]["geo"]
    assert unresolved["country"] is None
    assert unresolved["latitude"] is None


def test_write_attacker_profiles_is_idempotent(spark: SparkSession, tmp_lakehouse: Settings) -> None:
    write_silver_fixture(spark, tmp_lakehouse, *_fixture_rows())

    write_attacker_profiles(spark, tmp_lakehouse)
    first_count = (
        spark.read.format("delta").load(gold_path("attacker_profiles", tmp_lakehouse)).count()
    )
    write_attacker_profiles(spark, tmp_lakehouse)  # re-run against unchanged silver data
    second_count = (
        spark.read.format("delta").load(gold_path("attacker_profiles", tmp_lakehouse)).count()
    )

    assert first_count == second_count == 2  # noqa: PLR2004
