"""Bronze rows -> the unified silver event model.

One source (HoneyDB), so one mapper: ``map_honeydb``. ``schema`` holds the
shared silver shape that any future source's mapper would also target.
"""

from threatlake.transform.silver.honeydb import map_honeydb
from threatlake.transform.silver.schema import SILVER_EVENT_SCHEMA, conform_to_silver_schema

__all__ = ["SILVER_EVENT_SCHEMA", "conform_to_silver_schema", "map_honeydb"]
