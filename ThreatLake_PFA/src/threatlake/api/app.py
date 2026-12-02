"""Read-only HTTP API over the gold Delta tables, for the dashboard.

Tables are read with the `deltalake` package and pandas - no Spark, no JVM.
Run: uvicorn threatlake.api.app:app --app-dir src --port 8000
"""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
from deltalake import DeltaTable
from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware

from threatlake.common.paths import gold_path

app = FastAPI(title="ThreatLake PFA API")

# Lets the dashboard call the API from its own dev-server origin.
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://127.0.0.1:5173", "http://localhost:5173"],
    allow_methods=["GET"],
)


def read_gold_table(name: str) -> pd.DataFrame:
    """A whole gold table, or an empty one if the pipeline hasn't run yet."""
    path = gold_path(name)
    if not Path(path).exists():
        return pd.DataFrame()
    return DeltaTable(path).to_pandas(engine="datafusion")


def page(rows: pd.DataFrame, sort_by: str, ascending: bool, limit: int, offset: int) -> dict:
    """Sort, cut one page, and return it with the total row count."""
    if not rows.empty:
        rows = rows.sort_values(sort_by, ascending=ascending)
    items = rows.iloc[offset : offset + limit]
    # to_json writes timestamps as ISO strings and NaN as null.
    records = json.loads(items.to_json(orient="records", date_format="iso"))
    return {"total": len(rows), "limit": limit, "offset": offset, "items": records}


@app.get("/alerts")
def list_alerts(limit: int = Query(100, ge=1, le=10_000), offset: int = Query(0, ge=0)) -> dict:
    """Flagged IPs, most unusual (lowest anomaly_score) first."""
    return page(read_gold_table("alerts"), "anomaly_score", True, limit, offset)


@app.get("/attacker_profiles")
def list_attacker_profiles(
    limit: int = Query(100, ge=1, le=10_000), offset: int = Query(0, ge=0)
) -> dict:
    """Every attacker IP with its activity and location, busiest first."""
    return page(read_gold_table("attacker_profiles"), "total_events", False, limit, offset)
