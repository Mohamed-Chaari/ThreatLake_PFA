# ThreatLake

ThreatLake collects real attacks on honeypots from the HoneyDB community feed,
cleans them in a small Delta Lake with Spark, and flags the attacker IPs that
behave differently from the rest. A web dashboard shows the results.

I started it during my data engineering internship at Acteol and continued it as
my end-of-year academic project.

![ThreatLake dashboard, Alerts tab](ThreatLake_PFA/docs/screenshots/alerts.png)

## How it works

```
HoneyDB API -> bronze (raw) -> silver (clean) -> gold (profiles, alerts) -> FastAPI -> React dashboard
```

- **Bronze** keeps every line as it arrived. Broken lines go to a quarantine table.
- **Silver** keeps each event once, using a hash of the raw line.
- **Gold** has one profile per attacker IP, a timeline and the alerts.
- **Two detectors** write the alerts: an Isolation Forest, and a rule that flags
  any IP that touches more than one service.

Built with Python, PySpark, Delta Lake, scikit-learn and FastAPI.

## Results

Data from 25 November to 1 December 2026:

| Raw events | After deduplication | Attacker IPs | Flagged IPs |
| ---------- | ------------------- | ------------ | ----------- |
| 42,000     | 41,793              | 1,516        | 42          |

There are no labels, so precision and recall are unknown. Each day is a sample of
the feed, and the pipeline runs in batch on one machine.

## Run it

The code is in the [`ThreatLake_PFA`](ThreatLake_PFA) folder. Run every command
from there:

```bash
cd ThreatLake_PFA
```

- [Setup, commands and tests](ThreatLake_PFA/README.md)
- [Architecture, design choices and limits](ThreatLake_PFA/ARCHITECTURE.md)
- [Case study on my portfolio](https://mohamed-chaari.github.io/projects/threatlake)
