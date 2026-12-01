"""The silver events table: one cleaned row per honeypot event, in UTC."""

from pyspark.sql.types import DateType, IntegerType, StringType, StructField, StructType, TimestampType

SILVER_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),  # hash of the raw line: same event -> same id
        StructField("event_time", TimestampType()),
        StructField("ingest_date", DateType()),
        StructField("source_type", StringType()),
        StructField("source_event_type", StringType()),  # "<service>.<event>", e.g. "SSH.CONNECT"
        StructField("src_ip", StringType()),
        StructField("protocol", StringType()),
        StructField("attack_category", StringType()),  # "connection" or "service_probe"
        StructField("severity", IntegerType()),  # 1 = connection, 2 = probe
        StructField("session_id", StringType()),
        StructField("payload_hash", StringType()),
        StructField("raw_ref", StringType()),  # "honeydb:<record hash>", points back to bronze
    ]
)
