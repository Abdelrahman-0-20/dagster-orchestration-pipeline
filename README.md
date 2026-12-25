# dagster-orchestration-pipeline

[![verify](https://github.com/Abdelrahman-0-20/dagster-orchestration-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/Abdelrahman-0-20/dagster-orchestration-pipeline/actions/workflows/ci.yml) [![Live demo](https://img.shields.io/badge/live%20demo-streamlit-FF4B4B?logo=streamlit&logoColor=white)](https://dagster-orchestration-pipeline-octdjvn9cqwhx5yjkqhy2c.streamlit.app/) [![Python](https://img.shields.io/badge/Python-3.11+-blue?style=flat-square)](https://www.python.org) [![Dagster](https://img.shields.io/badge/Dagster-asset%20graph-4C32A8?style=flat-square)](https://dagster.io/) [![DuckDB](https://img.shields.io/badge/DuckDB-yellow?style=flat-square)](https://duckdb.org/)

Project #4 of a [data engineering portfolio](https://github.com/Abdelrahman-0-20/api-ingestion-pipeline) (companions: [API ingestion](https://github.com/Abdelrahman-0-20/api-ingestion-pipeline) · [analytics engineering](https://github.com/Abdelrahman-0-20/analytics-engineering-pipeline) · [dbt + DuckDB ELT](https://github.com/Abdelrahman-0-20/energy-analytics-dbt)).

**The orchestration axis:** [World Bank development indicators](https://api.worldbank.org) (no API key) → a **Dagster asset graph** (daily schedule, filesystem sensor, exponential-backoff retries, daily partitions for backfills) → typed layers in **DuckDB** → gold marts — proven by **42 pytest tests that never touch the network**, gated by `./verify.sh`, run by **GitHub Actions**. No cloud accounts, no API keys, no Docker: `pip install` and `dagster dev`.

**Live demo:** [dagster-orchestration-pipeline-octdjvn9cqwhx5yjkqhy2c.streamlit.app](https://dagster-orchestration-pipeline-octdjvn9cqwhx5yjkqhy2c.streamlit.app/) — deployed on Streamlit Community Cloud; CI keeps its data fresh forever.

## Table of Contents

- [Overview](#overview)
- [Highlights](#highlights)
- [Architecture](#architecture)
- [Prerequisites](#prerequisites)
- [Quick Start](#quick-start)
- [Dashboard](#dashboard)
- [Testing Philosophy](#testing-philosophy-fixtures-not-the-network)
- [Design Decisions](#design-decisions)
- [Roadmap](#roadmap)
- [Contributing](#contributing)
- [Community and Support](#community-and-support)
- [Author](#author)

## Overview

This project demonstrates orchestration as the core skill: dependencies encoded in Dagster assets, not in shell scripts or hope. A daily job refreshes World Bank data into layered DuckDB tables, with a named-error data contract between raw and silver, idempotent ingestion, and daily-partitioned backfills.

## Highlights

- **At a glance (verified against the live API):** 35,112 raw rows → 31,743 silver (3,369 policy-dropped: absent measurements + no-ISO entities, counted loudly) → 519 latest-value rows and 792 region aggregates across 6 regions · re-ingest inserted 0 duplicates (production idempotency) · named-error contract at the boundary · SHA-pinned reference data (checksum-verified before load) · asset graph order encoded in Dagster deps (gold can never run before silver).
- Dagster asset graph with a daily schedule, a filesystem sensor, exponential-backoff retries, and daily partitions for backfills.
- Content-addressed raw layer: byte-identical reruns, safe retries.
- 42 hermetic pytest tests using recorded fixtures — zero network access in tests.
- One `./verify.sh` gate: pytest + config/CI parse + compileall.
- CSV-first dashboard: CI exports gold tables back to the repo, so Streamlit Cloud needs no database.

## Architecture

```text
api.worldbank.org (paginated, retried)          ISO 3166 CSV (SHA-pinned)
        | fetch_world_bank (RetryPolicy x3)             | fetch_reference
        v                                              v
  raw_observations                              data/raw/iso3166.csv
  (content-addressed, ingest log,                      | reference_countries
   byte-identical rerun)                               | (sha-verified copy)
        | silver_layer                                       |
        v                                                    |
  silver_observations  <-- named ContractViolation ----------+
  (typed, conformed, deduped)    never silent drops          |
        +---------------------------------------------------+
        v
  gold_latest_by_country · gold_trend · gold_region_aggregate
        ^
        +-- gold_backfill (daily-partitioned — the backfill story)

dagster_pipeline: defs = Definitions(assets x6, job, daily schedule, sensor)
tests/: 42 hermetic tests (fixtures recorded once, zero network)
```

## Prerequisites

- Python 3.11+
- No API keys, cloud accounts, or Docker required.

## Quick Start

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

./verify.sh                        # the gate: pytest + config/CI parse + compileall
dagster dev                        # UI + daemon on localhost:3000
dagster job execute -m dagster_pipeline.definitions -j daily_world_bank_refresh
# the daily refresh: fetch -> reference -> silver -> gold (verified end-to-end
# against the live World Bank API; gold_backfill is partition-only, excluded)

streamlit run dashboard/app.py     # the gold-layer dashboard (see Dashboard)
```

Backfills: select a partition in the Dagster UI (gold_backfill is daily-partitioned), or from code:

```python
from dagster import materialize
from dagster_pipeline.assets import gold_backfill
materialize([gold_backfill], partition_key="2024-01-01")
```

## Dashboard

`dashboard/app.py` is a Streamlit app over the **gold layer only** — country trends (GDP/population with year-over-year metrics), regional totals, and a latest-value ranking with an aggregate filter.

Its data is **CSV-first**: the warehouse is a gitignored build artifact, so CI runs the production job, exports `dashboard/data/*.csv` (deterministic ORDER BYs — no churn commits) and commits them back with `[skip ci]`. Locally the app prefers the live warehouse and falls back to the CSVs; on Streamlit Cloud the CSVs are all it needs (that path is tested).

## Testing Philosophy: Fixtures, Not the Network

The World Bank responses used by tests are **recorded once** into `tests/fixtures/` and served through an injected fetch function — every test runs offline and deterministically. Dagster's network assets are replaced **by key** with stubs in tests, so the real dependency graph (including ordering) is exercised without a single HTTP call.

## Design Decisions

| Decision | Why |
|---|---|
| Asset deps encode production order | gold can never race silver; the daily job follows the graph, not hope |
| Network assets stubbed **by key** in tests | the real DAG is tested offline — stubs plug into the same dependency slots |
| Content-addressed raw layer | retries are safe (idempotent), reruns are byte-identical (proven by test) |
| Contract at raw → silver with a **named** error | violations fail loud and leave the previous silver untouched — never silent drops |
| Silver has no timestamps | silver is a deterministic function of raw → byte-identical rebuild without clock injection |
| SHA-pinned reference data | the ISO CSV is checksum-verified before load; tampered or stale files are refused |
| Serial executor (max_concurrent=1) | DuckDB is single-writer — parallel step workers fought over the file lock; serial execution is correct |
| Absent measurement is not a contract violation | 35k real rows taught this: null values and no-ISO entities are policy drops with loud counts |
| `RetryPolicy` x3 exponential on the fetch asset | transient API failures heal themselves; the landing layer makes retries free |
| Daily partitions on gold_backfill | backfills become first-class: re-run any window without touching the rest |
| Curated entity facts stay in `config.yaml` | thresholds and contracts are data, not code |

## Roadmap

- `dagster dev` screenshots in this README
- Wire the sensor's RunRequests to land incoming files (currently trigger-only)
- dbt on top of the gold layer (port project #3's pattern)

## Contributing

Contributions are welcome. To propose a change:

1. Open an issue first to describe the problem and your approach.
2. Fork the repository and create a feature branch.
3. Keep tests hermetic: use recorded fixtures, never live network calls in tests.
4. Run `./verify.sh` and make sure everything passes before opening a pull request.
5. Update `config.yaml` and this README when you change contracts, thresholds, or the DAG.

## Community and Support

- **Questions:** open an issue with what you expected, what happened, and the relevant logs.
- **Bugs:** include the Dagster run ID, the asset key involved, and whether the failure was in fetch, silver, or gold.
- **Ideas:** open an issue first; design changes should keep the offline-test and idempotency guarantees intact.
- Be respectful and keep discussions focused. Test data comes from a public API — do not add private credentials to the repo.

## Author

Abdelrahman Shaban — [GitHub](https://github.com/Abdelrahman-0-20) · [Portfolio](https://portfolio-website-red-one-18.vercel.app)
