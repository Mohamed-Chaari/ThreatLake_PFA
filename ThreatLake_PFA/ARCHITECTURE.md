# Architecture

Each stage below says what it does and why it is built that way. Numbers
come from a real run: one fetch for 2026-11-30, from a clean lakehouse.

| Stage | Result |
|---|---|
| Fetch | 6,000 events (6 pages spread over the day, 7 API requests) |
| Bronze | 6,000 rows, 0 quarantined |
| Silver | 6,000 distinct events |
| Gold `attacker_profiles` | 332 attacker IPs, 331 with a location |
| Gold `attack_timeline` | 38 (hour, category) rows |
| Gold `alerts` | 7 flagged IPs: 6 `ml`, 0 `rule`, 1 `both` |

## 1. Fetch — `scripts/fetch_honeydb.py`

Downloads real events from HoneyDB's community sensor feed (`GET
/api/sensor-data`) into `data/landing/honeydb/` as one JSON object per
line. Each request returns about 1,000 events, and pages are chained with
a `from-id` cursor that grows through the day. Reading pages in order
would only cover the first half hour, so the script finds where the day
starts and ends and fetches pages spread evenly across it.

**Why:** a whole-day sample with a handful of requests (free API limits).

## 2. Bronze — `ingestion/bronze.py`

Reads the landing files with Spark and parses each line against the
HoneyDB schema (`ingestion/honeydb_schema.py`). Lines that are not valid
JSON go to a quarantine table instead of failing the run. Every row keeps
its raw text and a hash of it. Ingested files are moved to `_processed/`,
never deleted.

**Why:** bronze is the untouched record of what arrived, so any later
stage can be rebuilt from it.

## 3. Silver — `transform/silver/honeydb.py`

Turns each bronze row into a clean event: UTC timestamp, attacker IP,
`source_event_type` such as `SSH.CONNECT`, and a simple category (a
`CONNECT` is a "connection", anything else a "service_probe"). `event_id`
is a hash of the raw line, so the same event fetched twice gets the same
id and is kept once.

**Why:** one clean, de-duplicated table that every gold table reads from.

## 4. Gold — `transform/gold/`

- **attacker_profiles:** one row per IP: event count, distinct services,
  first and last seen, and a location from offline MaxMind GeoLite2 files
  (`enrichment/geo.py`, no network call).
- **attack_timeline:** events per hour and category.
- **alerts:** written by the detectors (next section).

Every gold table is fully rebuilt and overwritten on each run.

**Why:** small, ready-to-read tables for the API. Overwriting makes
re-runs safe: they can never duplicate rows.

## 5. Detectors — `ml/`

The unit of analysis is the **attacker IP**, not the single event.
`features.py` does one `groupBy("src_ip")` over silver and gets two
features per IP: `total_events` and `distinct_services`. Then two
detectors look at the same rows:

- **IsolationForest** (`train_anomaly.py`) is unsupervised, because
  honeypot data has no "attack / not attack" labels. It flags the IPs
  that are easiest to isolate from the rest. `contamination=0.02` means
  it flags about 2% of IPs. That is a setting, not a measured rate. The
  seed is fixed and the rows are sorted by IP, so the same data always
  gives the same result. The model is saved with joblib.
- **Service-scan rule** (`rules.py`) flags an IP that touched more than
  one honeypot service (SSH, HTTP, ...). Real data set the threshold: in
  the day above, 331 of 332 IPs touched exactly one service. The one
  exception, 66.240.246.222, hit SSH, PostgreSQL and HTTP within 4
  seconds.

`detect.py` combines both into the gold `alerts` table: one row per
flagged IP, with `alert_source` = `ml`, `rule` or `both`.

**Why both:** the model finds "unusual" without saying why; the rule
finds one specific, explainable behaviour. On this day they agree on the
scanner (`both`).

## Validation against HoneyDB's known-bad list

There are no labels, so precision and recall can't be measured. As a
**validation signal (not ground-truth accuracy)**, each run fetches
HoneyDB's `/bad-hosts` list once (`enrichment/reputation.py`) and marks
every IP `known_bad` = true/false. If the list can't be fetched, the
pipeline keeps going with `known_bad` = null and prints a warning.

Real numbers, 7 days (2026-11-25 to 2026-12-01), 1,516 IPs:

| Group | IPs | Known bad |
|---|---|---|
| Flagged IPs (all alerts) | 42 | **45.2%** |
| Non-flagged IPs | 1,474 | **42.1%** |
| Flagged by IsolationForest only (`ml`) | 30 | 50.0% |
| Flagged by the rule (`rule` + `both`) | 12 | 33.3% |

How to read this honestly:

- The difference is small. The list comes from the **same HoneyDB
  network** as our events, and 42% of all IPs are on it, so it can't
  separate attackers from non-attackers on its own.
- The model's alerts are on the list somewhat more often than average
  (50% vs 42%).
- The rule's IPs are on it *less* often. HoneyDB ranks its list by how
  many times it saw a host, which favours high-volume IPs, while the
  rule's scanners send few events (7 to 56) across several services. The
  two signals measure different things.

## 6. API — `api/app.py`

FastAPI with two read-only endpoints, `GET /alerts` and `GET
/attacker_profiles`, each with `limit`/`offset`. It reads the gold
tables with the `deltalake` Python package and pandas.

**Why:** no Spark and no Java in the API process, so it starts in about
2 seconds and stays one short file.

## 7. Dashboard — `dashboard/src/`

React app with three tabs: **Alerts** (flagged IPs and which detector
fired), **Attackers** (sortable table with IP search) and **Map**
(Leaflet; marker size = number of events). The header shows the alert
count, the IP count and alerts per source. Both API calls are made once
when the page loads.

## Limitations

- **HoneyDB has no destination ports and no credentials.** Port-scan and
  brute-force detection are not possible with this source. That is why
  the rule counts services and why login features were dropped.
- **The rule fires rarely:** about one IP per sampled day. It is precise,
  not high-volume. On the day above it adds no IP that the model missed;
  its value is a clear, explainable reason.
- **A fetch is a sample, not the whole day,** so counts per hour are
  underestimates; the timeline shows *when* activity happens.
- **Batch, not real-time:** results are as fresh as the last
  `./manage.sh start` (or `run_pipeline.py`).
- **Local only:** one machine, local files.

## Future work

- **More data sources:** e.g. a Cowrie SSH honeypot (credentials,
  commands) or Suricata (ports, network alerts). Each needs one schema
  and one silver mapper.
- **Streaming:** Spark Structured Streaming for live ingestion and alerts.
- **AI SQL copilot:** ask questions in plain language, answered with
  validated, read-only SQL over the gold tables.
- **Supervised classifier:** trained on a labeled dataset (e.g.
  UNSW-NB15), to measure how well it transfers to honeypot traffic.
- **Cloud deployment:** the same Delta tables on cloud storage (e.g.
  Databricks or S3), with scheduled runs.
