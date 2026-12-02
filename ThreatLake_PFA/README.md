# ThreatLake PFA

ThreatLake collects **real attacks on honeypots** from the HoneyDB community
feed, stores them in a small Delta Lake (bronze → silver → gold), flags
suspicious attacker IPs with two detectors, and shows the results in a web
dashboard.

```
 HoneyDB API
     │  scripts/fetch_honeydb.py
     ▼
 data/landing/*.ndjson
     │
     ▼               Spark + Delta Lake (scripts/run_pipeline.py)
 ┌────────┐   ┌────────┐   ┌──────────────────────────────────┐
 │ BRONZE │ → │ SILVER │ → │ GOLD                              │
 │ raw    │   │ clean  │   │  attacker_profiles (per IP + map) │
 │ events │   │ events │   │  attack_timeline   (per hour)     │
 └────────┘   └────────┘   │  bad_hosts (HoneyDB reputation)   │
                           │  alerts  ◄── per-IP features      │
                           │              IsolationForest      │
                           │              + service-scan rule  │
                           └──────────────────────────────────┘
                                          │ read with deltalake (no Spark)
                                          ▼
                        FastAPI: GET /alerts, GET /attacker_profiles
                                          │
                                          ▼
                        React dashboard: Alerts · Attackers · Map
```

![Alerts tab](docs/screenshots/alerts.png)

## Run it

You need Python 3.11+, Java 21 (for Spark), Node 18+, and two things that
can't be committed:

- **HoneyDB API keys** (free at <https://honeydb.io>) in a `.env` file at
  the repo root: `HONEYDB_API_ID=...` and `HONEYDB_API_KEY=...`
- **GeoIP databases** `GeoLite2-City.mmdb` and `GeoLite2-ASN.mmdb` (free
  MaxMind account) in `data/geoip/`

One-time setup:

```bash
uv venv --python 3.11 .venv
uv pip install --python .venv/bin/python -e ".[dev]"
(cd dashboard && npm install)
```

Then:

```bash
./manage.sh start    # fetch 7 days of data (first time only), run the pipeline,
                     # start the API (:8000) and the dashboard (:5173)
./manage.sh status
./manage.sh stop
```

Open <http://127.0.0.1:5173>. The API is documented at
<http://127.0.0.1:8000/docs>.

Other scripts:

```bash
.venv/bin/python scripts/fetch_honeydb.py --days 7   # fetch the last 7 full days (49 requests)
.venv/bin/python scripts/compare_ml_vs_sort.py        # IsolationForest vs a plain sort by volume
.venv/bin/python scripts/inject_bad_lines.py          # demo only: 3 broken lines -> quarantine
```

## Tests

```bash
.venv/bin/python -m pytest -q
```

Tests never touch `data/`: each one builds its own small temporary lakehouse.

## Project layout

```
scripts/        fetch_honeydb.py, run_pipeline.py, compare_ml_vs_sort.py, inject_bad_lines.py
src/threatlake/
  common/       config (config/local.yaml), paths, Spark session
  ingestion/    bronze.py + honeydb_schema.py
  transform/    silver/honeydb.py, gold/attacker_profiles.py, gold/attack_timeline.py
  enrichment/   geo.py (offline GeoIP), reputation.py (HoneyDB known-bad list)
  ml/           features.py, train_anomaly.py, rules.py, detect.py
  api/          app.py
dashboard/src/  App.tsx, api.ts, AlertsView.tsx, AttackersView.tsx, MapView.tsx, KnownBadBadge.tsx
```

[ARCHITECTURE.md](ARCHITECTURE.md) explains each stage, the design choices
and the limitations. Earlier, larger versions are kept under the git tags
`v1-full` and `v2-before-final-simplification`.
