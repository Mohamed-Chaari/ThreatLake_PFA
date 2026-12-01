"""threatlake.ingestion.bronze_writer.write_bronze: end-to-end batch
ingestion against the checked-in NDJSON fixture
(tests/unit/fixtures/landing/honeydb/sample.ndjson - 8 valid lines, 1
deliberately malformed)."""

from __future__ import annotations

from typing import TYPE_CHECKING

from threatlake.common.paths import bronze_path, landing_path, quarantine_path
from threatlake.ingestion.bronze_writer import write_bronze
from threatlake.transform.silver.honeydb import map_honeydb
from tests.conftest import FIXTURES_LANDING

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

    from threatlake.common.config import Settings


def test_write_bronze_writes_valid_rows_and_quarantines_malformed(
    spark: SparkSession, bronze_settings: Settings
) -> None:
    result = write_bronze("honeydb", spark, bronze_settings)
    assert result.written == 8  # noqa: PLR2004
    assert result.quarantined == 1

    bronze_df = spark.read.format("delta").load(bronze_path("honeydb", bronze_settings))
    assert bronze_df.count() == 8  # noqa: PLR2004

    quarantine_df = spark.read.format("delta").load(quarantine_path("honeydb", bronze_settings))
    assert quarantine_df.count() == 1


def test_write_bronze_moves_processed_files_out_of_landing(
    spark: SparkSession, bronze_settings: Settings
) -> None:
    from pathlib import Path

    landing_dir = Path(landing_path("honeydb", bronze_settings))
    assert list(landing_dir.glob("*.ndjson")), "fixture file should exist before the run"

    write_bronze("honeydb", spark, bronze_settings)

    assert not list(landing_dir.glob("*.ndjson")), "landing dir should be empty after ingestion"
    processed = list(landing_dir.glob("_processed/**/*.ndjson"))
    assert len(processed) == 1


def test_write_bronze_is_a_noop_on_an_empty_landing_directory(
    spark: SparkSession, bronze_settings: Settings
) -> None:
    write_bronze("honeydb", spark, bronze_settings)  # first run consumes the fixture file
    result = write_bronze("honeydb", spark, bronze_settings)  # second run: nothing left to read
    assert result.written == 0
    assert result.quarantined == 0


def test_ingesting_the_same_day_twice_gives_the_same_silver_count(
    spark: SparkSession, bronze_settings: Settings
) -> None:
    """Re-fetching a day lands the same events again: bronze keeps both
    copies, but silver must not double-count them."""
    import shutil
    from pathlib import Path

    write_bronze("honeydb", spark, bronze_settings)
    once = map_honeydb(spark.read.format("delta").load(bronze_path("honeydb", bronze_settings))).count()

    # Land the exact same file again, as a second fetch of the same day would.
    landing_dir = Path(landing_path("honeydb", bronze_settings))
    shutil.copy(FIXTURES_LANDING / "honeydb" / "sample.ndjson", landing_dir / "sample_again.ndjson")
    write_bronze("honeydb", spark, bronze_settings)

    bronze = spark.read.format("delta").load(bronze_path("honeydb", bronze_settings))
    assert bronze.count() == 16  # noqa: PLR2004 - both copies of the 8 valid lines
    assert map_honeydb(bronze).count() == once == 8  # noqa: PLR2004
