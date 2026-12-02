"""scripts/inject_bad_lines.py: the demo lines land in the newest file and get quarantined."""

import os
import sys
from pathlib import Path

from threatlake.common.paths import landing_path
from threatlake.ingestion.bronze import write_bronze
from tests.conftest import REPO_ROOT

sys.path.insert(0, str(REPO_ROOT / "scripts"))
from inject_bad_lines import BAD_LINES, inject_bad_lines  # noqa: E402


def test_returns_none_when_nothing_is_waiting(tmp_path):
    assert inject_bad_lines(tmp_path) is None


def test_appends_to_the_newest_file_only(tmp_path):
    old, new = tmp_path / "old.ndjson", tmp_path / "new.ndjson"
    old.write_text("{}\n")
    new.write_text("{}\n")
    os.utime(old, (1, 1))  # make "old" clearly older

    assert inject_bad_lines(tmp_path) == new
    assert old.read_text() == "{}\n"
    assert new.read_text().splitlines()[1:] == BAD_LINES


def test_injected_lines_are_quarantined_by_bronze(spark, bronze_settings):
    # The fixture file already has 8 valid lines and 1 malformed one.
    landing_dir = Path(landing_path("honeydb", bronze_settings))
    inject_bad_lines(landing_dir)

    result = write_bronze(spark, bronze_settings)
    assert (result.written, result.quarantined) == (8, 1 + len(BAD_LINES))
