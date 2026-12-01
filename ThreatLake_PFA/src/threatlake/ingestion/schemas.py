"""Which raw JSON schema each honeypot source is parsed against in bronze.

One source today (``honeydb``, schema in ``honeydb_schema.py``). Adding a
second source means one new schema module plus one entry in ``_SCHEMAS``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from threatlake.ingestion.honeydb_schema import SCHEMA as HONEYDB_SCHEMA

if TYPE_CHECKING:
    from pyspark.sql.types import StructType

__all__ = ["SOURCE_TYPES", "SchemaError", "source_schema"]

_SCHEMAS: dict[str, StructType] = {"honeydb": HONEYDB_SCHEMA}

#: Honeypot source types the pipeline ingests.
SOURCE_TYPES: tuple[str, ...] = tuple(_SCHEMAS)


class SchemaError(RuntimeError):
    """Raised for a source type that has no registered schema."""


def source_schema(source_type: str) -> StructType:
    """Return the explicit StructType bronze parses ``source_type`` lines with."""
    try:
        return _SCHEMAS[source_type]
    except KeyError:
        raise SchemaError(
            f"Unknown source type {source_type!r}. Expected one of: {', '.join(SOURCE_TYPES)}"
        ) from None
