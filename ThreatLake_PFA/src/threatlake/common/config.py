"""Load ``config/local.yaml`` into one small, typed Settings object.

The YAML file is the single source of truth. There are no environment
variable overrides: the project only runs locally, so one file is enough.
Tests that need different paths build their own Settings (tests/conftest.py).
"""

from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path

import yaml
from pydantic import BaseModel, ConfigDict

# This file is src/threatlake/common/config.py, so the repo root is 4 levels up.
REPO_ROOT = Path(__file__).resolve().parents[3]
CONFIG_FILE = REPO_ROOT / "config" / "local.yaml"


class _Section(BaseModel):
    # extra="forbid": a typo in local.yaml fails loudly instead of being ignored.
    model_config = ConfigDict(extra="forbid", frozen=True)


class StorageSettings(_Section):
    root: str  # the lakehouse: bronze/, silver/, gold/ live under here
    quarantine: str  # lines that were not valid JSON
    landing: str  # raw NDJSON files written by scripts/fetch_honeydb.py


class TableSettings(_Section):
    # Logical table name -> folder name, per medallion layer.
    bronze: dict[str, str] = {}
    silver: dict[str, str] = {}
    gold: dict[str, str] = {}


class SparkSettings(_Section):
    app_name: str = "threatlake-pfa"
    master: str = "local[2]"
    shuffle_partitions: int = 8
    log_level: str = "WARN"
    conf: dict[str, str] = {}  # passed to the SparkSession builder as-is


class MLSettings(_Section):
    model_path: str  # where the trained IsolationForest is saved


class Settings(_Section):
    storage: StorageSettings
    tables: TableSettings
    spark: SparkSettings = SparkSettings()
    ml: MLSettings


def load_settings(path: Path = CONFIG_FILE) -> Settings:
    """Read and validate one YAML config file."""
    with path.open() as handle:
        return Settings(**yaml.safe_load(handle))


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """The project's settings, read from disk once per process."""
    return load_settings()


def honeydb_headers() -> dict:
    """HoneyDB API headers from the repo's .env (real environment variables win).

    Raises KeyError if the keys are missing.
    """
    env_file = REPO_ROOT / ".env"
    if env_file.is_file():
        for line in env_file.read_text().splitlines():
            if "=" in line and not line.startswith("#"):
                key, value = line.split("=", 1)
                os.environ.setdefault(key.strip(), value.strip().strip("'\""))
    return {
        "X-HoneyDb-ApiId": os.environ["HONEYDB_API_ID"],
        "X-HoneyDb-ApiKey": os.environ["HONEYDB_API_KEY"],
    }
