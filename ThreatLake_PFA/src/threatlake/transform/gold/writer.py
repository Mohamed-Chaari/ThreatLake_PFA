"""Write a gold table by fully replacing it, so re-running never duplicates rows."""

from pyspark.sql import DataFrame

from threatlake.common.config import Settings
from threatlake.common.paths import gold_path


def write_gold_table(df: DataFrame, table: str, settings: Settings | None = None) -> None:
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        gold_path(table, settings)
    )
