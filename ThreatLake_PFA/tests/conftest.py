"""Shared fixtures. Tests never touch data/: each one gets its own temp lakehouse."""

import shutil
from pathlib import Path

import pytest

from threatlake.common.config import MLSettings, StorageSettings, get_settings

REPO_ROOT = Path(__file__).resolve().parents[1]
FIXTURES_LANDING = REPO_ROOT / "tests" / "unit" / "fixtures" / "landing"
# MaxMind's small official test databases (81.2.69.142 is London in them).
GEOIP_CITY_TEST_DB = REPO_ROOT / "tests" / "unit" / "fixtures" / "geoip" / "GeoIP2-City-Test.mmdb"
GEOIP_ASN_TEST_DB = REPO_ROOT / "tests" / "unit" / "fixtures" / "geoip" / "GeoLite2-ASN-Test.mmdb"


def settings_under(tmp_path: Path, landing: Path | None = None):
    """The real config, with every storage location moved under tmp_path."""
    return get_settings().model_copy(
        update={
            "storage": StorageSettings(
                root=str(tmp_path / "lakehouse"),
                quarantine=str(tmp_path / "quarantine"),
                landing=str(landing or tmp_path / "landing"),
            ),
            "ml": MLSettings(model_path=str(tmp_path / "models" / "model.joblib")),
        }
    )


@pytest.fixture
def tmp_lakehouse(tmp_path):
    return settings_under(tmp_path)


@pytest.fixture
def bronze_settings(tmp_path):
    """Like tmp_lakehouse, plus a COPY of the landing fixtures (bronze moves files away)."""
    landing = tmp_path / "landing"
    shutil.copytree(FIXTURES_LANDING, landing)
    return settings_under(tmp_path, landing=landing)


@pytest.fixture(scope="session")
def spark():
    """One SparkSession for the whole test run (starting the JVM is the slow part)."""
    from threatlake.common.spark import get_spark, stop_spark

    session = get_spark()
    yield session
    stop_spark()
