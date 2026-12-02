"""scripts/fetch_honeydb.py date logic (pure functions, no API calls)."""

import sys
from datetime import date

from tests.conftest import REPO_ROOT

sys.path.insert(0, str(REPO_ROOT / "scripts"))
from fetch_honeydb import days_to_fetch, request_count  # noqa: E402


def test_one_day_is_just_the_last_day():
    assert days_to_fetch(1, date(2026, 12, 1)) == ["2026-12-01"]


def test_seven_days_end_on_the_last_day_oldest_first():
    assert days_to_fetch(7, date(2026, 12, 1)) == [
        "2026-11-25", "2026-11-26", "2026-11-27", "2026-11-28", "2026-11-29", "2026-11-30", "2026-12-01",
    ]


def test_days_cross_month_and_year_boundaries():
    assert days_to_fetch(3, date(2027, 1, 1)) == ["2026-12-30", "2026-12-31", "2027-01-01"]


def test_request_count_includes_one_extra_request_per_day():
    assert request_count(days=1, slices=6) == 7
    assert request_count(days=7, slices=6) == 49  # the manage.sh default, under the 100 limit
