#!/usr/bin/env python3
"""Fetch real events from HoneyDB's community feed into the landing folder.

The API returns ~1,000 events per request and pages with a `from-id` cursor
that grows through the day. Instead of reading the first pages only (the
first ~30 minutes), we sample pages spread across the whole day:
  1. the day's first page       -> cursor where the day starts
  2. the next day's first page  -> cursor where the day ends
  3. evenly spaced cursors in between, one page each
Default: 6 slices = 7 requests, ~6,000 events.

Credentials: HONEYDB_API_ID and HONEYDB_API_KEY in the repo's .env file.
Usage: python scripts/fetch_honeydb.py [--date YYYY-MM-DD] [--slices 1-9]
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


def main() -> None:
    yesterday = (datetime.now(UTC) - timedelta(days=1)).date().isoformat()
    parser = argparse.ArgumentParser(description="Fetch one day of HoneyDB events.")
    parser.add_argument("--date", default=yesterday, help="day to fetch (default: yesterday, UTC)")
    parser.add_argument("--slices", type=int, default=6, choices=range(1, 10), help="pages across the day")
    args = parser.parse_args()

    print(f"Fetching HoneyDB events for {args.date}...")
    events = fetch_day(args.date, args.slices)

    landing_dir = Path(landing_path("honeydb"))
    landing_dir.mkdir(parents=True, exist_ok=True)
    out_file = landing_dir / f"honeydb_{args.date}.ndjson"
    out_file.write_text("".join(json.dumps(event) + "\n" for event in events))
    print(f"Wrote {len(events)} events to {out_file}")


if __name__ == "__main__":
    main()
