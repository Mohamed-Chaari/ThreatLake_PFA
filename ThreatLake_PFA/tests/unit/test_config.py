"""threatlake.common.config: local.yaml loads, and typos are rejected."""

from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import ValidationError

from threatlake.common.config import Settings, get_settings, load_settings


def test_get_settings_loads_local_yaml() -> None:
    settings = get_settings()
    assert settings.env == "local"
    assert settings.tables.bronze == {"honeydb": "bronze_honeydb"}
    assert settings.tables.gold["attacker_profiles"] == "attacker_profiles"


def test_missing_config_file_raises(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        load_settings(tmp_path / "does_not_exist.yaml")


def test_unknown_field_is_rejected() -> None:
    """extra='forbid' catches config drift instead of silently ignoring a typo."""
    with pytest.raises(ValidationError):
        Settings(
            storage={"root": "x", "quarantine": "y", "landing": "z"},
            tables={},
            ml={"model_path": "m"},
            made_up_field=1,
        )
