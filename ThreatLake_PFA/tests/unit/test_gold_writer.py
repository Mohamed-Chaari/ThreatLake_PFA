"""transform.gold.writer: a second write replaces the table instead of appending."""

from threatlake.common.paths import gold_path
from threatlake.transform.gold.writer import write_gold_table


def test_write_gold_table_replaces_previous_contents(spark, tmp_lakehouse):
    write_gold_table(spark.createDataFrame([(1,), (2,)], ["id"]), "demo", tmp_lakehouse)
    write_gold_table(spark.createDataFrame([(3,)], ["id"]), "demo", tmp_lakehouse)

    rows = spark.read.format("delta").load(gold_path("demo", tmp_lakehouse)).collect()
    assert [r["id"] for r in rows] == [3]
