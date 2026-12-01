"""common.config: local.yaml loads, and typos in it are rejected."""

import pytest
from pydantic import ValidationError

from threatlake.common.config import Settings, get_settings, load_settings


def test_local_yaml_loads():
    settings = get_settings()
    assert settings.tables.bronze == {"honeydb": "bronze_honeydb"}
    assert settings.tables.gold["alerts"] == "alerts"


def test_missing_config_file_raises(tmp_path):
    with pytest.raises(FileNotFoundError):
        load_settings(tmp_path / "does_not_exist.yaml")


def test_unknown_key_is_rejected():
    with pytest.raises(ValidationError):
        Settings(
            storage={"root": "x", "quarantine": "y", "landing": "z"},
            tables={},
            ml={"model_path": "m"},
            made_up_key=1,
        )
