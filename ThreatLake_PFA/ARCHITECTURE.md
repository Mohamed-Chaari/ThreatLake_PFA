# Architecture

ThreatLake PFA is a deliberately small project: one real data source, a
batch medallion pipeline, two detectors, a two-route API and a three-tab
dashboard. Everything runs locally. This document walks the data flow
stage by stage, explains the main design choices, states the known
limitations plainly, and lists what is left for future work.

## Data flow

```
HoneyDB API
   |  scripts/fetch_honeydb.py: one authenticated HTTP call per page
   v
data/landing/honeydb/*.ndjson          (one JSON event per line)
   |
BRONZE   ingestion/bronze_writer.py + bronze_transform.py
   |     Parse each line against config/schema/honeydb.py. Lines that are
   |     not valid JSON go to a quarantine table; the rest are appended to
   |     bronze_honeydb, stamped with ingest time and a content hash.
   |     Ingested files are moved (never deleted) to _processed/<date>/.
   v
SILVER   transform/silver/honeydb.py + schema.py
   |     Map bronze rows to one unified event schema (event_time, src_ip,
   |     attack_category, severity, ...). Full recompute + overwrite on
   |     every run, so re-running never creates duplicates.
   v
GOLD     transform/gold/attacker_profiles.py, attack_timeline.py
   |     attacker_profiles: one row per attacker IP (counts, first/last
   |     seen, GeoIP location). attack_timeline: events per hour and
   |     category. Both are full recomputes written with overwrite.
   v
ML       ml/features.py -> ml/train_anomaly.py -> ml/score_events.py
   |     Trailing-window features per source IP; an IsolationForest is
   |     trained on them and saved with joblib; every new event is scored
   |     by the model AND by ml/rules.py's port-scan rule. Results are
   |     written to ml_scores (overwritten each run) with
   |     alert_source = ml | rule | both.
   v
API      api/app.py
   |     GET /alerts            ml_scores joined with silver, flagged only
   |     GET /attacker_profiles gold profiles, busiest first, with lat/lon
   v
DASHBOARD  dashboard/src: Alerts table, Attackers table, Map (Leaflet)
```

`scripts/run_pipeline.py` runs bronze -> silver -> gold -> train -> score
once and prints real row counts at every stage. `manage.sh start` wraps
fetch + pipeline + starting the API and dashboard.

## Measured on a real run

Fresh lakehouse, one HoneyDB fetch for 2026-11-30 (default 3,000 events,
which covers the first ~30 minutes of that day):

| Stage | Rows |
|---|---|
| Bronze (`bronze_honeydb`) | 3,000 written, 0 quarantined |
| Silver (`events`) | 3,000 |
| Gold `attacker_profiles` | 147 attacker IPs, 147 of 147 geo-located |
| Gold `attack_timeline` | 2 (one hour x two categories) |
| IsolationForest | 51 of 3,000 events flagged (1.7%, contamination=0.02) |
| `ml_scores` / `GET /alerts` | 3,000 scored, 51 alerts: 51 `ml`, 0 `rule`, 0 `both` |

## Design choices

**Configuration in one file.** `config/local.yaml` is loaded into a small
pydantic `Settings` model (`common/config.py`). Unknown keys are rejected,
so a typo fails loudly. There are no environment-variable overrides; tests
build their own `Settings` pointing at a temp directory.

**UTC everywhere.** `common/spark.py` sets `TZ=UTC` before the JVM
starts. `spark.sql.session.timeZone=UTC` alone is not enough: when PySpark
hands a timestamp back to Python it uses the JVM's OS timezone, which
would shift every `event_time` on a non-UTC machine.
`tests/unit/test_spark_timezone.py` checks the round trip.

**Batch, not streaming.** HoneyDB is fetched as a batch of events that
already happened, so a streaming engine would have nothing live to
process. One script that runs the whole chain is easier to run, test and
explain.

**Silver and gold are full recomputes.** Each run overwrites them from
the layer below. That is simple and always correct at this data size. The
trade-off: it would get slow at much larger volumes, where incremental
MERGE updates would be needed.

**Two detectors.** IsolationForest is unsupervised: honeypot data has no
"attack / not attack" labels, so the model can only flag events that are
unusual compared with the rest of the batch. It is evaluated by how many
events it flags, not by accuracy. The port-scan rule is a fixed threshold
(more than 5 distinct destination ports from one IP within the trailing
window). It fires per event, with no fixed quota of alerts per batch.

**GeoIP is offline.** `enrichment/geo.py` reads local MaxMind GeoLite2
files: no network call, no API key at run time. An IP that does not
resolve (private range, database gap) gets null coordinates. That is
normal, not an error.

**joblib, not MLflow.** One model, trained once per run. A
`joblib.dump`/`joblib.load` round trip is the whole persistence story.

## Known limitations (stated, not hidden)

HoneyDB's community feed is real, but thin. Per event it carries the
service, the event type (`CONNECT`/`INFO`/`RX`/`TX`), the attacker IP, a
session id and a payload hash. Some consequences:

- **No destination port, so the port-scan rule never fires on real
  data.** `dst_port` is null for every HoneyDB event, so the
  distinct-ports feature is always 0 and the rule's threshold is never
  reached. The 0 `rule` alerts in the table above are this limitation, not
  a bug. The rule is unit-tested and works on data that has ports. It is
  kept because it is the right detector for a source that reports them.
  For now, IsolationForest produces every real alert.
- **No credentials.** `credentials_attempted` is always false, so the
  login-attempt features are always 0 as well.
- **Coarse categories.** Only two `attack_category` values occur
  (`connection` = severity 1, `service_probe` = severity 2). HoneyDB has
  no severity concept of its own, so this split is a simple, documented
  choice.
- **A fetch is a sample of the day, not all of it.** HoneyDB records far
  more events per day than a few API requests return, so
  `fetch_honeydb.py` samples `--slices` pages (default 6, ~1,000 events
  each) spread evenly across the day. It jumps between them with the
  `from-id` cursor, using 7 requests in total. Busy hours are covered,
  but every hour is undercounted, so `attack_timeline` shows *when*
  activity happens, not exact totals.

## Future work

- **SOC copilot**: natural-language questions turned into SQL by an LLM.
  The SQL would be validated against an AST allow-list (SELECT only, gold
  tables only, capped LIMIT) before it runs. Removed from this version to
  keep the scope explainable. It is in git tag `v1-full`.
- **Multi-source ingestion**: more honeypots (e.g. Cowrie for SSH
  credentials and commands, Suricata for network alerts). Each would be
  one schema file plus one silver mapper into the same unified schema. A
  source that reports ports would also let the port-scan rule fire.
- **Streaming**: Structured Streaming for bronze and silver, with a live
  alerts feed, once there is a live source to read from.
- **Supervised classification**: a classifier trained on a labeled
  benchmark dataset (e.g. UNSW-NB15). The question to measure is how well
  it transfers to honeypot traffic it was never trained on.
