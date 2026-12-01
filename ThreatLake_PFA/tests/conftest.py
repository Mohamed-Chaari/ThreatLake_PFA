"""Shared pytest fixtures.

Tests never write into the developer's real lakehouse: every fixture that
needs storage returns a copy of the real Settings with all storage roots
(and the model path) pointed at pytest's own temp directory.
"""

from __future__ import annotations

import shutil
from collections.abc import Iterator
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

from threatlake.common.config import MLSettings, Settings, StorageSettings, get_settings

REPO_ROOT = Path(__file__).resolve().parents[1]


def settings_under(tmp_path: Path, landing: Path | None = None) -> Settings:
    """The real config, but with every location moved under ``tmp_path``."""
    return get_settings().model_copy(
        update={
            "storage": StorageSettings(
                root=str(tmp_path / "lakehouse"),
                quarantine=str(tmp_path / "quarantine"),
                landing=str(landing or tmp_path / "landing"),
            ),
            "ml": MLSettings(model_path=str(tmp_path / "models" / "isolation_forest.joblib")),
        }
    )


@pytest.fixture
def tmp_lakehouse(tmp_path: Path) -> Settings:
    """Settings whose every storage root lives in an isolated temp directory."""
    return settings_under(tmp_path)


#: Checked-in NDJSON fixtures for bronze ingestion tests.
FIXTURES_LANDING = REPO_ROOT / "tests" / "unit" / "fixtures" / "landing"

#: Official MaxMind test-data .mmdb files (small, public, made for exactly
#: this purpose) - see https://github.com/maxmind/MaxMind-DB/tree/main/test-data.
#: Deterministic and offline, unlike the real GeoLite2 databases (65MB/12MB,
#: gitignored under data/geoip/ - see ARCHITECTURE.md), so tests never
#: depend on those being present on disk.
GEOIP_CITY_TEST_DB = REPO_ROOT / "tests" / "unit" / "fixtures" / "geoip" / "GeoIP2-City-Test.mmdb"
GEOIP_ASN_TEST_DB = REPO_ROOT / "tests" / "unit" / "fixtures" / "geoip" / "GeoLite2-ASN-Test.mmdb"


@pytest.fixture
def bronze_settings(tmp_path: Path) -> Settings:
    """Like tmp_lakehouse, plus a fresh COPY of the landing fixtures.

    write_bronze moves files out of the landing directory as it ingests
    them, so pointing it at the checked-in fixtures directly would empty
    tracked files in the repo.
    """
    landing = tmp_path / "landing"
    shutil.copytree(FIXTURES_LANDING, landing)
    return settings_under(tmp_path, landing=landing)


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    """A session-scoped local SparkSession with Delta enabled.

    Session-scoped because JVM startup dominates the runtime of these tests.
    """
    from threatlake.common.spark import get_spark, stop_spark

    session = get_spark()
    yield session
    stop_spark()
