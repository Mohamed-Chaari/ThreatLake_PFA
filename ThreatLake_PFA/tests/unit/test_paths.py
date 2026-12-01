"""common.paths: every location resolves under the configured folders."""

from pathlib import Path

from threatlake.common.paths import bronze_path, gold_path, landing_path, quarantine_path, silver_path


def test_table_paths_use_the_layer_and_the_configured_table_name(tmp_lakehouse):
    root = Path(tmp_lakehouse.storage.root).resolve()
    assert bronze_path("honeydb", tmp_lakehouse) == str(root / "bronze" / "bronze_honeydb")
    assert silver_path("events", tmp_lakehouse) == str(root / "silver" / "events")
    assert gold_path("alerts", tmp_lakehouse) == str(root / "gold" / "alerts")


def test_unlisted_table_names_are_used_as_they_are(tmp_lakehouse):
    root = Path(tmp_lakehouse.storage.root).resolve()
    assert gold_path("demo", tmp_lakehouse) == str(root / "gold" / "demo")


def test_landing_and_quarantine_are_per_source(tmp_lakehouse):
    assert landing_path("honeydb", tmp_lakehouse).endswith("/landing/honeydb")
    assert quarantine_path("honeydb", tmp_lakehouse).endswith("/quarantine/honeydb")
