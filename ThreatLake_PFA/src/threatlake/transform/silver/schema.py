"""The unified security event model every honeypot source is mapped into.

Today one source (HoneyDB) is mapped here - see
``threatlake.transform.silver.honeydb`` for its field-by-field mapping. The
schema is source-neutral on purpose, so a second source would only need a
new mapper, not a new silver table.

event_id
    ``sha2(source_type || ':' || _record_hash, 256)``. A content hash, not a
    random UUID: re-processing the same bronze row (the at-least-once gap
    documented in ``threatlake.ingestion.bronze_writer``) always produces
    the same event_id, so a re-ingested file can't create a second event.

event_time
    The event's own timestamp (UTC), not ingestion time. Null when the
    source timestamp is missing or unparseable - the row is still kept.

attack_category
    A small, original, coarse taxonomy (recon, credential_access,
    command_execution, malware_delivery, network_intrusion, service_probe,
    service_start, session_summary, connection, network_flow, other). Not
    derived from an external standard. HoneyDB only produces two of these
    (connection, service_probe); the rest exist so a richer source can be
    added later without changing the schema.

severity
    Normalized to 1-5, 5 = most severe. HoneyDB has no native severity, so
    its mapper assigns a documented, intentionally simple value.

credentials_attempted / attempted_username / attempted_password
    credentials_attempted is always true/false, never null. HoneyDB's feed
    never carries credentials, so for it this is always False and the
    username/password stay null.

payload_hash
    The honeypot's own hash of the captured payload (never recomputed here).

raw_ref
    ``source_type || ':' || _record_hash`` - resolves back to the exact
    bronze row and its full raw JSON (``_raw``), so nothing dropped from
    silver is ever lost.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

__all__ = ["SILVER_EVENT_SCHEMA", "SilverSchemaError", "conform_to_silver_schema"]


class SilverSchemaError(RuntimeError):
    """Raised when mapped rows violate the unified schema's NOT NULL columns."""


#: Coarse, original cross-source attack taxonomy. See module docstring.
ATTACK_CATEGORIES = frozenset(
    {
        "recon",
        "credential_access",
        "command_execution",
        "malware_delivery",
        "network_intrusion",
        "service_probe",
        "service_start",
        "session_summary",
        "connection",
        "network_flow",
        "other",
    }
)

SILVER_EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("event_time", TimestampType(), True),
        StructField("ingest_date", DateType(), False),
        StructField("source_type", StringType(), False),
        StructField("source_event_type", StringType(), True),
        StructField("src_ip", StringType(), True),
        StructField("src_port", IntegerType(), True),
        StructField("dst_ip", StringType(), True),
        StructField("dst_port", IntegerType(), True),
        StructField("protocol", StringType(), True),
        StructField("attack_category", StringType(), True),
        StructField("severity", IntegerType(), True),
        StructField("session_id", StringType(), True),
        StructField("credentials_attempted", BooleanType(), False),
        StructField("attempted_username", StringType(), True),
        StructField("attempted_password", StringType(), True),
        StructField("payload_hash", StringType(), True),
        StructField("description", StringType(), True),
        StructField("raw_ref", StringType(), False),
    ]
)


def conform_to_silver_schema(df: DataFrame) -> DataFrame:
    """Select and cast ``df`` to exactly :data:`SILVER_EVENT_SCHEMA` - column
    names, order, and types - then verify the schema's NOT NULL columns are
    actually non-null.

    That second step matters: ``.cast()`` only changes a column's *type*.
    Spark infers a DataFrame's nullability from the expression tree that
    produced it, not from a target StructType you select against - so
    without an explicit check, a mapper bug that leaves e.g. ``event_id``
    null would silently pass through instead of failing where it happened.
    """
    conformed = df.select(
        *[F.col(field.name).cast(field.dataType).alias(field.name) for field in SILVER_EVENT_SCHEMA]
    )
    _assert_not_null(conformed)
    return conformed


def _assert_not_null(df: DataFrame) -> None:
    required = [field.name for field in SILVER_EVENT_SCHEMA if not field.nullable]
    if not required:
        return
    null_counts = df.select(
        *[F.sum(F.col(name).isNull().cast("int")).alias(name) for name in required]
    ).first()
    assert null_counts is not None  # noqa: S101 - always exactly one row from an unconditional select
    violations = {name: null_counts[name] for name in required if null_counts[name]}
    if violations:
        raise SilverSchemaError(
            f"Silver rows violate NOT NULL columns: {violations}. This is a mapper "
            "bug, not bad input data - every mapper must always populate these columns."
        )
