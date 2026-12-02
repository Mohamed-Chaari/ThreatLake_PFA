#!/usr/bin/env python3
"""Fetch real events from HoneyDB's community feed into the landing folder.

The API returns ~1,000 events per request and pages with a `from-id` cursor
that grows through the day. Instead of reading the first pages only (the
first ~30 minutes), we sample pages spread across the whole day:
  1. the day's first page       -> cursor where the day starts
  2. the next day's first page  -> cursor where the day ends
  3. evenly spaced cursors in between, one page each
Default: 6 slices = 7 requests, ~6,000 events per day.
--days N fetches the last N full days (ending yesterday, UTC), one file per day.

Credentials: HONEYDB_API_ID and HONEYDB_API_KEY in the repo's .env file.
Usage: python scripts/fetch_honeydb.py [--days N] [--date YYYY-MM-DD] [--slices 1-9]
"""

import argparse
import json
import os
import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import requests

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "src"))

from threatlake.common.paths import landing_path  # noqa: E402

API_URL = "https://honeydb.io/api/sensor-data"
MAX_REQUESTS = 100  # stay well inside the free API limits


def days_to_fetch(days: int, last_day: date) -> list[str]:
    """The `days` dates ending with last_day, oldest first, as YYYY-MM-DD."""
    return [(last_day - timedelta(days=offset)).isoformat() for offset in range(days - 1, -1, -1)]


def request_count(days: int, slices: int) -> int:
    """Each day costs its slices plus one request to find where the day ends."""
    return days * (slices + 1)


def load_credentials() -> dict:
    """API headers from .env (real environment variables take priority)."""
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


def fetch_page(session: requests.Session, day: str, from_id: int | None) -> tuple[list, int]:
    """One page of events for `day`, and the cursor after it."""
    params = {"sensor-data-date": day}
    if from_id is not None:
        params["from-id"] = from_id
    response = session.get(API_URL, params=params, timeout=30)
    response.raise_for_status()
    events_part, cursor_part = response.json()  # shape: [{"data": [...]}, {"from_id": n}]
    return events_part["data"], cursor_part["from_id"]


def fetch_day(day: str, slices: int) -> list:
    session = requests.Session()
    session.headers.update(load_credentials())

    events, day_start = fetch_page(session, day, None)
    next_day = (date.fromisoformat(day) + timedelta(days=1)).isoformat()
    _, day_end = fetch_page(session, next_day, None)
    print(f"  slice 1/{slices}: {len(events)} events")

    step = (day_end - day_start) // slices
    for i in range(1, slices):
        page, _ = fetch_page(session, day, day_start + i * step)
        events.extend(page)
        print(f"  slice {i + 1}/{slices}: {len(page)} events")
    return events


def write_landing_file(day: str, events: list) -> Path:
    landing_dir = Path(landing_path("honeydb"))
    landing_dir.mkdir(parents=True, exist_ok=True)
    out_file = landing_dir / f"honeydb_{day}.ndjson"
    out_file.write_text("".join(json.dumps(event) + "\n" for event in events))
    return out_file


def main() -> None:
    yesterday = (datetime.now(UTC) - timedelta(days=1)).date()
    parser = argparse.ArgumentParser(description="Fetch full days of HoneyDB events.")
    parser.add_argument("--days", type=int, default=1, help="how many days, ending yesterday (UTC)")
    parser.add_argument("--date", type=date.fromisoformat, default=yesterday, help="last day to fetch")
    parser.add_argument("--slices", type=int, default=6, choices=range(1, 10), help="pages per day")
    args = parser.parse_args()

    requests_needed = request_count(args.days, args.slices)
    print(f"Fetching {args.days} day(s) x {args.slices} slices = {requests_needed} API requests")
    if requests_needed > MAX_REQUESTS:
        sys.exit(f"That is more than {MAX_REQUESTS} requests: use fewer --days or --slices.")

    for day in days_to_fetch(args.days, args.date):
        print(f"{day}:")
        out_file = write_landing_file(day, fetch_day(day, args.slices))
        print(f"  -> {out_file.name}")


if __name__ == "__main__":
    main()
