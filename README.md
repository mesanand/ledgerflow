# Ledgerflow

**End-to-end personal-finance ELT:** a Plaid-style CDC feed is loaded into DuckDB, modelled with dbt,
categorised by rules + merchant memory + a scikit-learn model, screened by explainable anomaly
detectors, orchestrated with Dagster, and gated by GitHub Actions. One command runs it all.

[![CI](https://github.com/mesanand/ledgerflow/actions/workflows/ci.yml/badge.svg)](https://github.com/mesanand/ledgerflow/actions/workflows/ci.yml)
![python](https://img.shields.io/badge/python-3.11%2B-blue) ![dbt](https://img.shields.io/badge/dbt-1.10-orange) ![duckdb](https://img.shields.io/badge/warehouse-DuckDB-yellow) ![dagster](https://img.shields.io/badge/orchestration-Dagster-purple)

![Dashboard: spending](docs/img/dashboard_spending.png)

| Anomalies (every flag explains itself) | Subscriptions, price changes, data and model quality |
|---|---|
| ![anomalies](docs/img/dashboard_anomalies.png) | ![quality](docs/img/dashboard_quality.png) |

dbt lineage, from the static docs site (`ledgerflow run --docs` → `dbt/target/static_index.html`, published to GitHub Pages by CI):
![dbt lineage](docs/img/dbt_lineage.png)

## Results (measured against hidden ground truth, not claimed)

The generator knows the true category of every transaction and which ones it corrupted. The
warehouse never sees that file; `ledgerflow.evaluation` scores the finished marts against it.

| Metric (24 months, ~2.2k transactions, ~3.6k CDC events) | seed 42 | seeds 7 / 2024 |
|---|---|---|
| End-to-end categorisation accuracy | **96.9 %** | 98.1 % / 98.1 % |
| Transactions left in the review queue (Uncategorized) | 2.5 % | 1.5 % / 1.3 % |
| ML accuracy on **never-seen merchants with no rule** (merchant-grouped CV) | **72.4 %** | 83.2 % / 77.6 % |
| … above the 0.55 confidence gate | 83.9 % | 80.4 % / 77.6 % |
| Majority-class baseline, same split | 22.0 % | 11.2 % / 16.2 % |
| Anomaly recall (34 injected: spikes, duplicates, new-merchant charges) | **94.1 %** | 82.4 % / 91.2 % |
| Anomaly precision | **86.5 %** | 80.0 % / 72.1 % |
| dbt nodes built and tested per run | 19 models · 93 data tests · 5 unit tests | |
| Warm end-to-end runtime (laptop) | ~13 s | |
| 10× volume (16.8k txns / 28.9k events), cold | 95 s, categorisation 99.5 %, anomaly recall 94 % / precision 58 % | |

Where categories come from (seed 42): rules 66 %, user labels 16 %, merchant memory 14 %, ML 2 %,
unresolved 2.5 %. The model carries only the last mile, which is exactly what you want from the
most expensive, least explainable layer.

## Quickstart

```bash
python -m venv .venv && source .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -e ".[dev,dashboard,orchestration]"

ledgerflow run --docs            # generate → extract/load → dbt → ML → dbt → evaluate (+ docs)
streamlit run dashboard/app.py   # http://localhost:8501  (?view=anomalies deep-links a tab)
dagster dev -f orchestration/definitions.py   # asset graph + daily schedule on :3000
pytest                           # 25 tests: unit, ingestion fault-injection, Dagster wiring, full e2e
```

Other entry points: `ledgerflow ingest --as-of 2026-06-30T06:00` (incremental sync at a simulated
provider clock), `ledgerflow run --no-regenerate` (re-sync; must insert 0 events),
`ledgerflow run --scale 10` (benchmark), `ledgerflow evaluate`.

## How it works

```
MockBankAPI (/transactions/sync: cursor, added/modified/removed, pending→posted)
   │  land every page as JSON → load raw.* in ONE transaction with the cursor (idempotent, content-hash PK)
   ▼
dbt phase 1  staging (types, sign flip) → CDC merge → merchant normalisation → rules + merchant memory
   ▼
scikit-learn  TF-IDF char/word n-grams + amount → LogisticRegression, merchant-grouped CV, confidence gate
   ▼
dbt phase 2  final category (+lineage) → fct_transactions (contract) → spend · cashflow · subscriptions · anomalies
   ▼
evaluation vs ground truth  ·  Streamlit  ·  dbt docs  ·  Dagster asset metadata
```

**Read [ARCHITECTURE.md](ARCHITECTURE.md)** for every design decision and its trade-off (warehouse,
orchestration, CDC handling, why no incremental fact table, why no Terraform, model evaluation, anomaly
statistics).

## Repository layout

```
pipelines/ledgerflow/   generator/ (synthetic bank)  ingestion/ (API client + loader)  ml/  evaluation.py  pipeline.py  cli.py
dbt/                    models/{staging,intermediate,marts/{core,finance,anomalies}}  seeds/  macros/  tests/ (singular)
orchestration/          Dagster definitions (assets, dbt integration, schedule)
dashboard/              Streamlit app (reads marts only)
tests/                  pytest: generator, ingestion (idempotency, fault injection, replay), ML, Dagster, e2e
.github/workflows/      ci.yml (lint → test → pipeline → deploy docs), nightly.yml (scheduled refresh)
docs/                   screenshots + result snapshots
```

## CI/CD

| Job | What it proves |
|---|---|
| **Lint** | `ruff` (lint + format) and `sqlfluff` with the dbt templater on every model |
| **Unit tests** | generator invariants, ingestion idempotency, cursor atomicity under a simulated outage, landing-zone replay, model beats baseline on unseen merchants, Dagster lineage wiring |
| **Pipeline** | full `ledgerflow run`; every dbt test, unit test and contract passes; a re-run inserts **0** events; e2e quality thresholds hold; metrics are posted to the job summary |
| **Deploy (main)** | dbt docs → GitHub Pages (set repo variable `ENABLE_PAGES=true` after enabling Pages with source "GitHub Actions") |
| **Nightly** | two simulated daily syncs (backfill, then incremental), source freshness, warehouse published as an artifact |

## What's next

See "Known limitations" in [ARCHITECTURE.md](ARCHITECTURE.md). The short list: slim CI
(`state:modified+`), a feedback loop so "not an anomaly" clicks tune thresholds per user, a
`uv.lock`, and running the Snowflake target for real.

---
*All data is synthetic. No real financial data or credentials are used anywhere in this project.*
