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
   |     Parse each line against ingestion/honeydb_schema.py. Lines that are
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
   |     by the model AND by ml/rules.py's service-scan rule. Results are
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

One HoneyDB fetch for 2026-11-30 (6 slices spread over the day, 7 API
requests, 6,000 events covering 19 of 24 UTC hours). The same file was
then ingested a second time on purpose, to check de-duplication:

| Stage | Rows |
|---|---|
| Bronze (`bronze_honeydb`) | 12,000 (the same 6,000 events ingested twice), 0 quarantined |
| Silver (`events`) | 6,000 (duplicates removed by event_id) |
| Gold `attacker_profiles` | 332 attacker IPs, 331 geo-located; 331 hit 1 service, 1 hit 3 |
| Gold `attack_timeline` | 38 (hour x category buckets) |
| IsolationForest | 118 of 6,000 events flagged (2.0%, contamination=0.02) |
| `ml_scores` / `GET /alerts` | 6,000 scored, 125 alerts: 97 `ml`, 7 `rule`, 21 `both` |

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
events it flags, not by accuracy. The service-scan rule is a fixed
threshold: more than one distinct service from one IP within the 60-second
trailing window. It fires per event, with no fixed quota of alerts per
batch, and its reason fits in one sentence. See the next section for how
it was chosen.

## The service-scan rule: why it changed and how the threshold was chosen

**Why it changed.** The rule used to be a *port*-scan rule: more than 5
distinct destination ports per IP. HoneyDB never reports a destination
port, so `dst_port` was null for every real event and the rule fired 0
times. On the first real run, all 51 alerts came from IsolationForest.
HoneyDB does report which emulated service was hit (SSH, HTTP, Redis,
...). An IP probing several services in a burst is the service-level
version of a port scan, so the rule now counts distinct services. The
service is the first part of silver's `source_event_type`, e.g. `SSH` in
`SSH.CONNECT`.

**How the threshold was chosen, from real data.** Two early samples (two
days, 30-105 minutes each, 241 IPs) had no IP on more than one service.
A whole-day sample (2026-11-30, 6,000 events, 332 IPs) gave:

| Distinct services per IP in a 60 s window | Events | IPs |
|---|---|---|
| 1 | 5,972 | 331 |
| 2 | 7 | 1 |
| 3 | 21 | 1 (same IP) |

The one outlier, 66.240.246.222, hit SSH, PostgreSQL and HTTP within 4
seconds. Normal traffic never went above 1, so the rule flags **more than
1**. That is the smallest value normal traffic never reached. "More than
2" would only describe this one IP's count of 3.

**Rule vs. model on the same IP.** Before the services feature existed,
IsolationForest flagged none of this IP's 28 events. With the feature as a
model input, the model flags the 21 events where all three services are in
the window. The rule flags all 28: 21 show up as `both`, and 7 (the
earlier, two-service events) as `rule` only. The rule catches the scan
earlier, and it can say exactly why.

**What to expect.** The rule is rare by design: about one scanning IP per
sampled day. It is a precise detector for one specific behaviour, not a
high-volume one. The same feature is also one of IsolationForest's four
inputs. It replaced the dst-port count, which was always 0 on HoneyDB
and told the model nothing.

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

- **No destination port.** `dst_port` is null for every HoneyDB event, so
  nothing in the pipeline relies on ports. This is why the scan rule
  counts services instead (see above).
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
  source that reports ports would allow a port-scan rule next to the
  service-scan rule.
- **Streaming**: Structured Streaming for bronze and silver, with a live
  alerts feed, once there is a live source to read from.
- **Supervised classification**: a classifier trained on a labeled
  benchmark dataset (e.g. UNSW-NB15). The question to measure is how well
  it transfers to honeypot traffic it was never trained on.
