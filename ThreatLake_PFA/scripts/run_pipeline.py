#!/usr/bin/env python3
"""Run the whole pipeline once and print real row counts at every stage:
landing files -> bronze -> silver -> gold -> detectors (gold `alerts`).

Usage (after scripts/fetch_honeydb.py): python scripts/run_pipeline.py
"""

import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "src"))

from threatlake.common.paths import bronze_path  # noqa: E402
from threatlake.common.spark import get_spark, stop_spark  # noqa: E402
from threatlake.enrichment.geo import GeoEnricher  # noqa: E402
from threatlake.ingestion.bronze import write_bronze  # noqa: E402
from threatlake.ml.detect import run_detection  # noqa: E402
from threatlake.transform.gold.attack_timeline import write_attack_timeline  # noqa: E402
from threatlake.transform.gold.attacker_profiles import write_attacker_profiles  # noqa: E402
from threatlake.transform.silver.honeydb import write_silver  # noqa: E402

# GeoLite2 files, downloaded once from a free MaxMind account (see README).
GEOIP_DIR = REPO_ROOT / "data" / "geoip"


def main() -> None:
    spark = get_spark()

    result = write_bronze(spark)
    bronze_rows = spark.read.format("delta").load(bronze_path("honeydb")).count()
    print(f"bronze:  {result.written} new rows, {result.quarantined} quarantined, {bronze_rows} in total")

    silver = write_silver(spark)
    print(f"silver:  {silver.count()} distinct events")

    with GeoEnricher(GEOIP_DIR / "GeoLite2-City.mmdb", GEOIP_DIR / "GeoLite2-ASN.mmdb") as geo:
        profiles = write_attacker_profiles(spark, geo)
    located = profiles.filter("latitude IS NOT NULL").count()
    print(f"gold:    attacker_profiles = {profiles.count()} IPs ({located} with a location)")
    print(f"         attack_timeline   = {write_attack_timeline(spark).count()} (hour, category) rows")

    alerts = run_detection(spark)
    by_source = alerts["alert_source"].value_counts().to_dict()
    print(f"alerts:  {len(alerts)} flagged IPs {by_source}")
    print(alerts.to_string(index=False))

    stop_spark()


if __name__ == "__main__":
    main()
