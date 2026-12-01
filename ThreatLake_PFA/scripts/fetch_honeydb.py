#!/usr/bin/env python3
"""Fetch REAL events from HoneyDB's community sensor-data feed and write
them into the landing zone as NDJSON, in the shape
``threatlake/ingestion/honeydb_schema.py`` and ``threatlake.ingestion.bronze_transform``
already expect.

ENDPOINT: ``GET https://honeydb.io/api/sensor-data`` (no ``/mydata`` -
that variant is scoped to one's own registered sensor, which this
project doesn't have; the plain path is the community-wide feed every
API key can read). Paginated via ``from-id``, ~1000 events per page -
confirmed against a real authenticated call, not HoneyDB's own docs
(their public API reference renders no static content a fetch can read).

SPREAD ACROSS THE DAY: reading pages one after another only covers the
first ~30 minutes of a day (3,000 events). Instead, this script samples
``--slices`` pages spread evenly over the whole day. That works because
``from-id`` is an event-id cursor that grows through the day and accepts
any value (verified: jumping to the middle cursor returned mid-day events):
  1. page 1 of the day        -> cursor near the day's first event
  2. page 1 of the NEXT day   -> cursor near the day's last event
  3. evenly spaced cursors in between, one page (~1000 events) each
Requests = slices + 1 (default 6 slices -> 7 requests, ~6,000 events).

AUTH: a direct ``requests`` call with the ``X-HoneyDb-ApiId``/
``X-HoneyDb-ApiKey`` headers, not the ``honeydb`` SDK package - a small,
auditable HTTP call instead of a new dependency.

CREDENTIALS: read from ``HONEYDB_API_ID``/``HONEYDB_API_KEY`` in the
repo's ``.env`` file (gitignored - see .gitignore), loaded by this
script directly rather than pulling in python-dotenv for two variables.
Real env vars already set in the shell take priority over ``.env``.

Usage::

    python scripts/fetch_honeydb.py
    python scripts/fetch_honeydb.py --date 2026-08-25 --slices 8
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

import requests  # noqa: E402

from threatlake.common.config import get_settings  # noqa: E402
from threatlake.common.paths import landing_path  # noqa: E402

_REPO_ROOT = Path(__file__).resolve().parent.parent
_ENV_FILE = _REPO_ROOT / ".env"

_API_URL = "https://honeydb.io/api/sensor-data"
_REQUEST_TIMEOUT_SECONDS = 30
_DEFAULT_SLICES = 6
_MAX_SLICES = 9  # keeps one fetch at <= 10 API requests


class HoneyDBFetchError(RuntimeError):
    """Raised when HoneyDB credentials are missing or a request fails."""


def _load_dotenv(path: Path) -> None:
    """Load ``KEY=VALUE`` lines from ``path`` into os.environ.

    Minimal by design: two variables don't justify a python-dotenv
    dependency. Never overrides a variable already set in the real
    environment - same precedence a real .env loader would give.
    """
    import os

    if not path.is_file():
        return
    for line in path.read_text().splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        key, _, value = stripped.partition("=")
        key = key.strip()
        value = value.strip().strip("'\"")
        os.environ.setdefault(key, value)


def _credentials() -> tuple[str, str]:
    import os

    _load_dotenv(_ENV_FILE)
    api_id = os.environ.get("HONEYDB_API_ID")
    api_key = os.environ.get("HONEYDB_API_KEY")
    if not api_id or not api_key:
        raise HoneyDBFetchError(
            "HONEYDB_API_ID / HONEYDB_API_KEY not set - add both to .env "
            "(see .env for the expected format) or export them before running this script."
        )
    return api_id, api_key


def _fetch_page(
    session: requests.Session, date: str, from_id: int | None
) -> tuple[list[dict[str, Any]], int | None]:
    params: dict[str, Any] = {"sensor-data-date": date}
    if from_id is not None:
        params["from-id"] = from_id
    response = session.get(_API_URL, params=params, timeout=_REQUEST_TIMEOUT_SECONDS)
    response.raise_for_status()
    payload = response.json()
    # Real response shape: [{"data": [...]}, {"from_id": <int>}] - confirmed
    # against a live authenticated call, not assumed from any spec.
    events: list[dict[str, Any]] = payload[0]["data"]
    next_from_id = payload[1].get("from_id")
    return events, next_from_id


def fetch_events(date: str, slices: int) -> list[dict[str, Any]]:
    """Fetch ``slices`` pages spread evenly across ``date`` (see module docstring)."""
    api_id, api_key = _credentials()
    session = requests.Session()
    session.headers.update({"X-HoneyDb-ApiId": api_id, "X-HoneyDb-ApiKey": api_key})

    # 1. The day's first page; its cursor marks where the day starts.
    events, day_start = _fetch_page(session, date, None)
    print(f"  slice 1/{slices}: {len(events)} events (start of day)")

    # 2. The next day's first cursor marks where this day ends.
    next_day = (datetime.fromisoformat(date) + timedelta(days=1)).date().isoformat()
    _, day_end = _fetch_page(session, next_day, None)
    if day_start is None or day_end is None:
        raise HoneyDBFetchError(f"Could not find the id range of {date} - pick a finished day.")

    # 3. One page at each evenly spaced cursor in between.
    step = (day_end - day_start) // slices
    for i in range(1, slices):
        page, _ = _fetch_page(session, date, day_start + i * step)
        events.extend(page)
        print(f"  slice {i + 1}/{slices}: {len(page)} events")
    return events


def write_landing_file(events: list[dict[str, Any]], date: str) -> Path:
    settings = get_settings()
    landing_dir = Path(landing_path("honeydb", settings))
    landing_dir.mkdir(parents=True, exist_ok=True)

    raw_lines = [json.dumps(event) for event in events]
    final_path = landing_dir / f"honeydb_{date}.ndjson"
    tmp_path = final_path.with_suffix(".tmp")
    tmp_path.write_text("\n".join(raw_lines) + "\n")
    tmp_path.replace(final_path)
    return final_path


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--date",
        default=(datetime.now(UTC) - timedelta(days=1)).date().isoformat(),
        help="sensor-data-date to fetch, YYYY-MM-DD (default: yesterday UTC - a "
        "full day's worth of events, unlike a partially-elapsed 'today').",
    )
    parser.add_argument(
        "--slices",
        type=int,
        default=_DEFAULT_SLICES,
        choices=range(1, _MAX_SLICES + 1),
        metavar=f"1-{_MAX_SLICES}",
        help=f"pages to sample across the day, ~1000 events each (default: {_DEFAULT_SLICES}).",
    )
    args = parser.parse_args()

    print(f"Fetching real HoneyDB community sensor-data for {args.date}...")
    events = fetch_events(args.date, args.slices)
    if not events:
        raise HoneyDBFetchError(
            f"HoneyDB returned zero events for {args.date} - try a different --date."
        )

    path = write_landing_file(events, args.date)
    print(f"\nWrote {len(events)} real events to {path}")
    print("\nSample event:")
    print(json.dumps(events[0], indent=2))


if __name__ == "__main__":
    main()
