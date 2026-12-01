"""Bronze: load raw HoneyDB NDJSON files from the landing folder into the
bronze Delta table. Lines that aren't valid JSON go to a quarantine table.
Ingested files are moved to landing/honeydb/_processed/<date>/, never deleted."""

from __future__ import annotations

import shutil
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from threatlake.common.config import Settings, get_settings
from threatlake.common.paths import bronze_path, landing_path, quarantine_path
from threatlake.ingestion.honeydb_schema import HONEYDB_SCHEMA

SOURCE = "honeydb"
METADATA_COLUMNS = ["ingest_date", "source_type", "_ingested_at", "_source_file", "_record_hash", "_raw"]

# Spark puts the text of any line that isn't valid JSON into this extra column.
_PARSE_SCHEMA = StructType([*HONEYDB_SCHEMA.fields, StructField("_corrupt_record", StringType())])


@dataclass(frozen=True)
class BronzeResult:
    written: int
    quarantined: int


def list_landing_files(landing_dir: Path) -> list[Path]:
    """NDJSON files waiting in the landing folder (the _processed/ archive is skipped)."""
    if not landing_dir.is_dir():
        return []
    return sorted(landing_dir.glob("*.ndjson"))


def parse_lines(raw: DataFrame, ingested_at: datetime) -> DataFrame:
    """Add metadata to each raw line (`_raw`, `_source_file`) and parse its JSON."""
    return raw.select(
        F.to_date(F.lit(ingested_at)).alias("ingest_date"),
        F.lit(SOURCE).alias("source_type"),
        F.lit(ingested_at).alias("_ingested_at"),
        "_source_file",
        F.sha2("_raw", 256).alias("_record_hash"),  # identical lines get identical hashes
        "_raw",
        F.from_json("_raw", _PARSE_SCHEMA, {"columnNameOfCorruptRecord": "_corrupt_record"}).alias("parsed"),
    )


def split_valid_and_malformed(parsed: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Valid rows keep the parsed event; malformed rows keep the error text."""
    malformed = F.col("parsed").isNull() | F.col("parsed._corrupt_record").isNotNull()
    valid = parsed.filter(~malformed).select(
        *METADATA_COLUMNS, F.col("parsed").dropFields("_corrupt_record").alias(SOURCE)
    )
    bad = parsed.filter(malformed).select(*METADATA_COLUMNS, F.col("parsed._corrupt_record").alias("_error"))
    return valid, bad


def write_bronze(spark: SparkSession, settings: Settings | None = None) -> BronzeResult:
    """Ingest every file in the landing folder, then archive those files."""
    settings = settings or get_settings()
    landing_dir = Path(landing_path(SOURCE, settings))
    files = list_landing_files(landing_dir)
    if not files:
        return BronzeResult(written=0, quarantined=0)

    ingested_at = datetime.now(UTC)
    raw = spark.read.text([str(f) for f in files]).select(
        F.col("value").alias("_raw"), F.input_file_name().alias("_source_file")
    )
    valid, malformed = split_valid_and_malformed(parse_lines(raw, ingested_at))
    result = BronzeResult(written=valid.count(), quarantined=malformed.count())

    valid.write.format("delta").mode("append").save(bronze_path(SOURCE, settings))
    if result.quarantined:
        malformed.write.format("delta").mode("append").save(quarantine_path(SOURCE, settings))

    archive = landing_dir / "_processed" / ingested_at.date().isoformat()
    archive.mkdir(parents=True, exist_ok=True)
    for file in files:
        shutil.move(file, archive / file.name)
    return result
