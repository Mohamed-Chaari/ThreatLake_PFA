#!/usr/bin/env python3
"""FOR LIVE DEMOS ONLY: show that broken input is quarantined, not crashed on.

Appends 3 malformed lines to the newest file waiting in the landing folder.
The next pipeline run then prints "bronze: N new rows, 3 quarantined".
Never use it on data you want to keep clean.

Usage:
  python scripts/fetch_honeydb.py      # a file must be waiting in landing
  python scripts/inject_bad_lines.py
  python scripts/run_pipeline.py
"""

import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "src"))

from threatlake.common.paths import landing_path  # noqa: E402

# Three different ways a line can be broken.
BAD_LINES = [
    '{"date_time": "2026-12-01 10:00:00.000", "remote_host": ',  # cut off mid-object
    "this line is not JSON at all",  # plain text
    '{"event": "CONNECT", "service": SSH}',  # unquoted value
]


def inject_bad_lines(landing_dir: Path) -> Path | None:
    """Append BAD_LINES to the newest waiting .ndjson file; None if there is none."""
    waiting = sorted(landing_dir.glob("*.ndjson"), key=lambda f: f.stat().st_mtime)
    if not waiting:
        return None
    newest = waiting[-1]
    with newest.open("a") as file:
        file.write("".join(line + "\n" for line in BAD_LINES))
    return newest


def main() -> None:
    target = inject_bad_lines(Path(landing_path("honeydb")))
    if target is None:
        sys.exit("No file waiting in landing (ingested files are archived). Fetch one first.")
    print(f"Appended {len(BAD_LINES)} malformed lines to {target.name} (demo only).")


if __name__ == "__main__":
    main()
