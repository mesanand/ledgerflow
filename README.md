<div align="center">

# Ledgerflow

**A production-style personal-finance data pipeline: bank feed in, trustworthy spending insights out.**

[![CI](https://github.com/mesanand/ledgerflow/actions/workflows/ci.yml/badge.svg)](https://github.com/mesanand/ledgerflow/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.11%2B-3776AB?logo=python&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-1.10-FF694B?logo=dbt&logoColor=white)
![DuckDB](https://img.shields.io/badge/DuckDB-warehouse-FFF000?logo=duckdb&logoColor=black)
![Dagster](https://img.shields.io/badge/Dagster-orchestration-4F43DD)
![scikit-learn](https://img.shields.io/badge/scikit--learn-ML-F7931E?logo=scikitlearn&logoColor=white)
![License: MIT](https://img.shields.io/badge/license-MIT-green)

[Architecture & decisions](ARCHITECTURE.md) · [Quickstart](#quickstart) · [Results](#results) · [How it works](#how-it-works)

</div>

![Dashboard](docs/img/dashboard_spending.png)

Ledgerflow ingests a **Plaid-style transaction feed** (with pending→posted transitions, edits and
deletions), models it in **dbt on DuckDB**, **categorises** every transaction through rules, user
memory and a **scikit-learn** model, flags **anomalies** with explainable statistics, and serves it all
in a **Streamlit** dashboard. **Dagster** orchestrates it, and **GitHub Actions** proves on every PR
that the whole thing still works.

The data is synthetic but deliberately messy, and the generator keeps a hidden answer key. Every
number below is **measured against that ground truth**, not estimated.

## Results

<table>
<tr>
<td align="center"><h3>96.9%</h3>categorisation accuracy<br/><sub>end to end, 2.2k transactions</sub></td>
<td align="center"><h3>2.5%</h3>left for manual review<br/><sub>confidence-gated</sub></td>
<td align="center"><h3>94%</h3>anomaly recall<br/><sub>at 86.5% precision</sub></td>
<td align="center"><h3>98</h3>dbt tests per build<br/><sub>93 data + 5 unit</sub></td>
<td align="center"><h3>~13 s</h3>full pipeline<br/><sub>warm, on a laptop</sub></td>
</tr>
</table>

| Metric | seed 42 | seed 7 | seed 2024 |
|---|---|---|---|
| End-to-end categorisation accuracy | **96.9 %** | 98.1 % | 98.1 % |
| Transactions routed to review (Uncategorized) | 2.5 % | 1.5 % | 1.3 % |
| ML accuracy on **never-seen merchants with no rule** | **72.4 %** | 83.2 % | 77.6 % |
| Majority-class baseline (same split) | 22.0 % | 11.2 % | 16.2 % |
| Anomaly recall (34 injected) | **94.1 %** | 82.4 % | 91.2 % |
| Anomaly precision | **86.5 %** | 80.0 % | 72.1 % |

At 10× volume (16.8k transactions, 28.9k CDC events) the cold run takes 95 s. Categorisation rises
to 99.5 % as labels accumulate. Anomaly precision drops to 58 % because the number of injected
anomalies stays fixed while natural outliers grow ([known limitation](ARCHITECTURE.md#known-limitations)).

## What it produces

**Explainable anomaly flags.** Every row in `fct_transaction_anomalies` says why it was raised:

| Detector | Example `reason` (real output) |
|---|---|
| Robust z-score | *$108.22 is 13.6 robust SDs above the Blue Bottle median of $5.61 (merchant baseline, 10 txns, last 180 days; IQR fence $13.53)* |
| Duplicate charge | *Same $28.52 charge at UNION NOODLE HOUSE on the same account 2 day(s) after transaction 583bc700…* |
| Large first-time merchant | *First-ever charge at LUXE WATCH CO ONLINE: $2247.22 is 24.5x the p90 of all variable spend ($91.84, last 180 days)* |

**Subscription and bill intelligence.** `fct_recurring_charges` detects cadence, monthly cost, next
expected charge, and price changes:

| Merchant | Before | After | Change | Date |
|---|---|---|---|---|
| Netflix | $15.49 | $17.99 | +16.1 % | 2025-04-08 |
| Comcast Xfinity | $79.99 | $84.99 | +6.3 % | 2025-09-09 |
| NYTimes (promo ended) | $4.25 | $17.00 | +300 % | 2025-11-18 |
| Rent (lease renewal) | $2,150 | $2,225 | +3.5 % | 2025-09-01 |

**Auditable categories.** Each transaction records *where* its category came from:

> rules 66 % · user labels 16 % · merchant memory 14 % · ML 2 % · unresolved 2.5 %

The model only handles the last mile. That's intentional: it's the most expensive and least
explainable layer.

| Anomalies | Data & model quality |
|---|---|
| ![anomalies](docs/img/dashboard_anomalies.png) | ![quality](docs/img/dashboard_quality.png) |

## How it works

```mermaid
flowchart LR
    A["Mock bank API<br/>Plaid /transactions/sync<br/>cursor · added/modified/removed"] -->|pages| B["Landing zone<br/>raw JSON, replayable"]
    B -->|one transaction<br/>events + cursor| C[("DuckDB raw")]
    C --> D["dbt phase 1<br/>staging → CDC merge →<br/>merchant normalisation →<br/>rules + merchant memory"]
    D --> E["scikit-learn<br/>TF-IDF + LogisticRegression<br/>merchant-grouped CV"]
    E --> F["dbt phase 2<br/>final category + lineage →<br/>fct_transactions (contract) →<br/>spend · cashflow · subscriptions · anomalies"]
    D --> F
    F --> G["Streamlit dashboard"]
    F --> H["Evaluation vs<br/>hidden ground truth"]
    F --> I["dbt docs<br/>(GitHub Pages)"]
```

| Stage | What happens | Key techniques |
|---|---|---|
| **Extract-load** | Page through the sync API, land each page as JSON, load `raw.*` | content-hashed PKs, `ON CONFLICT DO NOTHING`, atomic cursor, replay from landing |
| **Staging** | Type and rename; flip Plaid's sign convention once | views, 1:1 with sources |
| **CDC merge** | Latest event per transaction wins; deletes honoured; pendings superseded by their posted rows | window functions, dbt unit tests |
| **Categorise** | user label → regex rules (seed) → merchant memory → ML (≥ 0.55 confidence) → review queue | weak supervision, grouped CV, `category_source` lineage |
| **Marts** | star schema plus finance marts | contract-enforced fact, zero-filled month×category spine |
| **Anomalies** | three SQL detectors with consensus rules | log-space median/MAD, IQR fence, $25 materiality floor |
| **Quality gates** | reconciliation, transfer-leg balance, deletes honoured, ≤ 5 % unresolved | singular tests that fail the build |

Why the ML step sits *between* two dbt builds, why the fact table isn't incremental, why DuckDB and
Dagster, and why there's no Terraform: **[ARCHITECTURE.md](ARCHITECTURE.md)** covers every decision and
its trade-off.

dbt lineage, from the generated docs site:
![dbt lineage](docs/img/dbt_lineage.png)

## Tech stack

| Layer | Tools |
|---|---|
| Ingestion | Python, mock of Plaid `/transactions/sync` (swap in `plaid-python` behind the `BankClient` protocol) |
| Warehouse | DuckDB (Snowflake profile included) |
| Transformation | dbt-core 1.10, dbt-duckdb, dbt_utils: tests, unit tests, contracts, exposures, source freshness |
| ML | scikit-learn, pandas, joblib |
| Orchestration | Dagster + dagster-dbt (assets, daily schedule) and a dependency-free CLI |
| Dashboard | Streamlit, Plotly |
| Quality & CI | pytest, ruff, sqlfluff (dbt templater), GitHub Actions, GitHub Pages |

## Quickstart

```bash
git clone https://github.com/mesanand/ledgerflow.git && cd ledgerflow
python -m venv .venv && source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -e ".[dev,dashboard,orchestration]"

ledgerflow run --docs                    # generate → load → dbt → ML → dbt → evaluate (~1 min cold)
streamlit run dashboard/app.py           # http://localhost:8501
```

Then explore:

| Command | What you get |
|---|---|
| `dagster dev -f orchestration/definitions.py` | Asset graph spanning Python, dbt and ML, plus the daily schedule (:3000) |
| `cd dbt && dbt docs serve --profiles-dir .` | Model docs, column tests, full lineage (:8080) |
| `ledgerflow ingest --as-of 2026-06-30T06:00` | Incremental sync at a simulated provider clock |
| `ledgerflow run --no-regenerate` | Re-sync: must load **0** new events (idempotency) |
| `ledgerflow run --scale 10 --seed 7` | 10× volume benchmark on another seed |
| `pytest` | 25 tests: unit, fault injection, Dagster wiring, full e2e |
| `http://localhost:8501/?view=anomalies` | Deep link to a dashboard tab |

Outputs land in `reports/` (`pipeline_evaluation.json`, `run_summary.json`) and `artifacts/`
(the versioned model plus metadata).

## Testing & CI

| Layer | Coverage |
|---|---|
| **pytest (25)** | generator determinism and CDC invariants · idempotent re-sync · incremental sync · **cursor stays put when the provider dies mid-sync** · landing-zone replay · model beats baseline on unseen merchants · Dagster lineage wiring · full pipeline e2e with quality thresholds |
| **dbt (98)** | keys and relationships on every model · accepted values and ranges · 5 unit tests (normaliser, CDC merge, precedence, memory) · contract on `fct_transactions` · 5 business-invariant singular tests |
| **CI** (`ci.yml`) | ruff + sqlfluff → pytest → full pipeline + idempotency assertion + e2e → metrics in the job summary → dbt docs to Pages on `main` |
| **Nightly** (`nightly.yml`) | backfill then incremental sync, source freshness, warehouse published as an artifact |

## Project tour

```
pipelines/ledgerflow/
  generator/        synthetic bank: merchants, pending→posted, refunds, price changes, injected anomalies
  ingestion/        BankClient protocol, MockBankAPI, idempotent loader + landing-zone replay
  ml/               categoriser: features, grouped-CV evaluation, training, model registry metadata
  pipeline.py       two-phase orchestration used by the CLI, CI and tests
  evaluation.py     scores the marts against hidden ground truth
dbt/
  models/staging/   sources + typed views
  models/intermediate/  CDC merge, merchant normalisation, rules, merchant memory, final category
  models/marts/     core (star schema) · finance · anomalies
  seeds/            category taxonomy + budgets, regex rules (analyst-owned)
  tests/            business-invariant singular tests
orchestration/      Dagster definitions
dashboard/          Streamlit app (reads marts only)
tests/              pytest suite
docs/               screenshots + result snapshots
```

## Roadmap

- Slim CI: build only `state:modified+` against the `main` manifest
- Feedback loop: "not an anomaly" clicks tune thresholds per user
- Plaid sandbox client behind the existing `BankClient` protocol
- Run the Snowflake target for real; add Terraform at that point
- `uv.lock` for fully reproducible environments

---

<sub>All data is synthetic. No real financial data or credentials are used anywhere in this project. MIT licensed.</sub>
