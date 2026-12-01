"""transform.silver.honeydb.map_honeydb: field mapping, category/severity, de-duplication."""

from datetime import date

from pyspark.sql.types import DateType, StringType, StructField, StructType

from threatlake.ingestion.honeydb_schema import HONEYDB_SCHEMA
from threatlake.transform.silver.honeydb import map_honeydb
from threatlake.transform.silver.schema import SILVER_SCHEMA

BRONZE_SCHEMA = StructType(
    [
        StructField("ingest_date", DateType()),
        StructField("source_type", StringType()),
        StructField("_record_hash", StringType()),
        StructField("honeydb", HONEYDB_SCHEMA),
    ]
)


def bronze_row(record_hash="abc123", **event_fields):
    event = dict.fromkeys(HONEYDB_SCHEMA.fieldNames())
    event.update(
        date_time="2026-08-02 09:00:01.500", session="sess-a1", protocol="TCP", event="CONNECT",
        service="SSH", remote_host="198.51.100.23", data_hash="d41d8cd98f00b204e9800998ecf8427e",
    )
    event.update(event_fields)
    return {"ingest_date": date(2026, 8, 2), "source_type": "honeydb", "_record_hash": record_hash, "honeydb": event}


def map_rows(spark, *rows):
    return map_honeydb(spark.createDataFrame(list(rows), schema=BRONZE_SCHEMA))


def test_output_has_exactly_the_silver_columns_and_types(spark):
    def columns(schema):
        return [(f.name, f.dataType) for f in schema]

    assert columns(map_rows(spark, bronze_row()).schema) == columns(SILVER_SCHEMA)


def test_connect_event_fields(spark):
    row = map_rows(spark, bronze_row()).first()
    assert row["src_ip"] == "198.51.100.23"
    assert row["protocol"] == "tcp"
    assert row["source_event_type"] == "SSH.CONNECT"
    assert row["session_id"] == "sess-a1"
    assert row["payload_hash"] == "d41d8cd98f00b204e9800998ecf8427e"
    assert row["raw_ref"] == "honeydb:abc123"
    assert row["event_time"].isoformat() == "2026-08-02T09:00:01.500000"


def test_connect_is_connection_and_anything_else_is_service_probe(spark):
    connect = map_rows(spark, bronze_row()).first()
    probe = map_rows(spark, bronze_row(event="RX", service="FTP")).first()
    assert (connect["attack_category"], connect["severity"]) == ("connection", 1)
    assert (probe["attack_category"], probe["severity"], probe["source_event_type"]) == ("service_probe", 2, "FTP.RX")


def test_the_same_raw_line_twice_becomes_one_event(spark):
    assert map_rows(spark, bronze_row(), bronze_row()).count() == 1
    assert map_rows(spark, bronze_row(record_hash="a"), bronze_row(record_hash="b")).count() == 2
