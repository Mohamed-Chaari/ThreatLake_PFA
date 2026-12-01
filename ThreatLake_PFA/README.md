# ThreatLake PFA

A small, local-only threat-detection lakehouse built on **real honeypot
data**:

```
HoneyDB fetch -> Bronze -> Silver -> Gold (attacker_profiles, attack_timeline)
  -> 2 detectors (IsolationForest + service-scan rule)
  -> FastAPI (GET /alerts, GET /attacker_profiles)
  -> dashboard (Alerts, Attackers, Map)
```

Every stage is plain batch PySpark + Delta Lake on the local filesystem.
[ARCHITECTURE.md](ARCHITECTURE.md) explains each stage, the design
choices, the known limitations, and what is left for future work.

## Project layout

```
src/threatlake/
  common/       config (local.yaml -> Settings), paths, SparkSession builder
  ingestion/    bronze: landing NDJSON -> parsed Delta rows (+ quarantine),
                and honeydb_schema.py (the raw JSON schema)
  transform/
    silver/     bronze -> one unified event schema (HoneyDB mapper)
    gold/       silver -> attacker_profiles, attack_timeline
  enrichment/   offline GeoIP lookups (MaxMind GeoLite2) for attacker_profiles
  ml/           features, IsolationForest training, service-scan rule, scoring
  api/          FastAPI app with two read-only routes
config/         local.yaml (all settings)
scripts/        fetch_honeydb.py, run_pipeline.py
dashboard/      React + TypeScript app: Alerts, Attackers, Map
tests/unit/     one test file per module
manage.sh       start / stop / status for the whole stack
```

## Running it

Requirements: Python 3.11+, Java 21 (Spark), Node 18+ (dashboard).

You also need:

- **HoneyDB API credentials**: a free API ID and key from
  <https://honeydb.io>, in a `.env` file at the repo root
  (`HONEYDB_API_ID=...`, `HONEYDB_API_KEY=...`). `.env` is gitignored.
- **GeoIP databases**: `GeoLite2-City.mmdb` and `GeoLite2-ASN.mmdb` from a
  free MaxMind account (<https://www.maxmind.com/en/geolite2/signup>),
  placed in `data/geoip/`. Without them the gold step stops with a clear
  `FileNotFoundError`.

One-time setup:

```bash
uv venv --python 3.11 .venv
uv pip install --python .venv/bin/python -e ".[dev]"
(cd dashboard && npm install)
```

Then either use the helper script:

```bash
./manage.sh start    # fetch HoneyDB data (first time only), run the pipeline,
                     # start the API (:8000) and dashboard (:5173)
./manage.sh status
./manage.sh stop
```

or run each step by hand:

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 21)        # macOS
.venv/bin/python scripts/fetch_honeydb.py                # -> data/landing/honeydb/
.venv/bin/python scripts/run_pipeline.py                 # bronze -> ... -> scores
.venv/bin/uvicorn threatlake.api.app:app --app-dir src --port 8000
cd dashboard && npm run dev                              # in a second terminal
```

API examples:

```bash
curl "http://127.0.0.1:8000/alerts?limit=10"
curl "http://127.0.0.1:8000/attacker_profiles?limit=10"
```

## Tests

```bash
.venv/bin/python -m pytest -q
```

60 tests, covering bronze, silver, gold, geo enrichment, features, both
detectors, config/paths/Spark setup and both API routes. Tests never touch
`data/`; each one uses its own temp lakehouse.

## Previous, larger version

The earlier full version (SOC copilot, a synthetic cowrie source, an
overview tab and more) is kept under the git tag `v1-full`:

```bash
git checkout v1-full
```

`docs/study/` was written for that version, so parts of it describe code
that is no longer here.
