"""Every location ThreatLake PFA reads or writes, built in one place.

All paths come from ``config/local.yaml``: the ``storage`` section gives the
root folders, and the ``tables`` section maps a logical table name to its
folder name (falling back to the logical name itself).
"""

from __future__ import annotations

from pathlib import Path

from threatlake.common.config import Settings, get_settings


def _absolute(location: str) -> Path:
    return Path(location).expanduser().resolve()


def _table_path(layer: str, table: str, settings: Settings | None) -> str:
    settings = settings or get_settings()
    folder = getattr(settings.tables, layer).get(table, table)
    return str(_absolute(settings.storage.root) / layer / folder)


def bronze_path(source: str, settings: Settings | None = None) -> str:
    """Raw, parsed events for one source (only ``honeydb`` here)."""
    return _table_path("bronze", source, settings)


def silver_path(table: str, settings: Settings | None = None) -> str:
    """The cleaned, unified events table."""
    return _table_path("silver", table, settings)


def gold_path(table: str, settings: Settings | None = None) -> str:
    """Aggregated tables the API and dashboard read."""
    return _table_path("gold", table, settings)


def landing_path(source: str, settings: Settings | None = None) -> str:
    """Folder where fetched NDJSON files wait to be ingested."""
    settings = settings or get_settings()
    return str(_absolute(settings.storage.landing) / source)


def quarantine_path(source: str, settings: Settings | None = None) -> str:
    """Where lines that were not valid JSON are kept for inspection."""
    settings = settings or get_settings()
    return str(_absolute(settings.storage.quarantine) / source)
