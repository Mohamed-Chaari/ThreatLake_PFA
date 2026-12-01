"""ingestion.bronze, against the checked-in sample file: 8 valid lines, 1 malformed."""

import shutil
from datetime import UTC, datetime
from pathlib import Path

from threatlake.common.paths import bronze_path, landing_path, quarantine_path
from threatlake.ingestion.bronze import parse_lines, split_valid_and_malformed, write_bronze
from threatlake.transform.silver.honeydb import map_honeydb
from tests.conftest import FIXTURES_LANDING

GOOD_LINE = '{"event": "CONNECT", "service": "SSH", "remote_host": "1.2.3.4"}'


def _split(spark, *lines):
    raw = spark.createDataFrame([(line, "x.ndjson") for line in lines], ["_raw", "_source_file"])
    return split_valid_and_malformed(parse_lines(raw, datetime(2026, 8, 2, 12, 0, tzinfo=UTC)))


def test_valid_and_malformed_lines_are_split(spark):
    valid, malformed = _split(spark, GOOD_LINE, "not json at all")
    assert [r["_raw"] for r in valid.collect()] == [GOOD_LINE]
    assert [r["_raw"] for r in malformed.collect()] == ["not json at all"]
    assert malformed.first()["_error"] is not None


def test_valid_rows_carry_metadata_and_the_parsed_event(spark):
    row = _split(spark, GOOD_LINE)[0].first()
    assert row["honeydb"]["remote_host"] == "1.2.3.4"
    assert row["source_type"] == "honeydb"
    assert row["ingest_date"].isoformat() == "2026-08-02"
    assert len(row["_record_hash"]) == 64  # sha256 of the raw line


def test_write_bronze_writes_valid_rows_and_quarantines_the_rest(spark, bronze_settings):
    result = write_bronze(spark, bronze_settings)

    assert (result.written, result.quarantined) == (8, 1)
    assert spark.read.format("delta").load(bronze_path("honeydb", bronze_settings)).count() == 8
    assert spark.read.format("delta").load(quarantine_path("honeydb", bronze_settings)).count() == 1


def test_ingested_files_are_archived_and_a_rerun_does_nothing(spark, bronze_settings):
    landing_dir = Path(landing_path("honeydb", bronze_settings))
    write_bronze(spark, bronze_settings)

    assert not list(landing_dir.glob("*.ndjson"))
    assert len(list(landing_dir.glob("_processed/*/*.ndjson"))) == 1
    assert write_bronze(spark, bronze_settings).written == 0


def test_ingesting_the_same_day_twice_gives_the_same_silver_count(spark, bronze_settings):
    """Bronze keeps both copies; silver must not count them twice."""
    write_bronze(spark, bronze_settings)
    landing_dir = Path(landing_path("honeydb", bronze_settings))
    shutil.copy(FIXTURES_LANDING / "honeydb" / "sample.ndjson", landing_dir / "sample_again.ndjson")
    write_bronze(spark, bronze_settings)

    bronze = spark.read.format("delta").load(bronze_path("honeydb", bronze_settings))
    assert bronze.count() == 16
    assert map_honeydb(bronze).count() == 8
