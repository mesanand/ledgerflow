# Architecture

> **2-minute version.** Ledgerflow is an ELT pipeline for personal bank transactions.
> A Plaid-style `/transactions/sync` feed (simulated, because real bank credentials are off
> the table) is landed as raw JSON, loaded idempotently into **DuckDB**, and modelled with
> **dbt** (staging → intermediate → marts, 93 data tests + 5 unit tests, contracts on the
> fact table). Categorisation is layered: **user label → seed-driven regex rules → merchant
> memory → scikit-learn model → "Uncategorized" review queue**. Three explainable
> statistical detectors flag anomalies. **Dagster** orchestrates the same code as
> software-defined assets. **GitHub Actions** lints, tests, runs the whole pipeline, and
> publishes dbt docs. Everything is scored against hidden ground truth, so every metric
> in the README is measured, not claimed.

```mermaid
flowchart LR
    subgraph Source["Bank aggregator (simulated)"]
        API["MockBankAPI<br/>/transactions/sync<br/>cursor + added/modified/removed"]
    end
    subgraph EL["Extract-Load (Python)"]
        LAND["Landing zone<br/>data/landing/*.json<br/>(immutable, replayable)"]
        RAW[("DuckDB raw.*<br/>content-hash PK<br/>atomic cursor")]
    end
    subgraph DBT1["dbt phase 1"]
        STG["staging<br/>types, sign flip"] --> CUR["int: current_state<br/>(CDC merge)"]
        CUR --> NORM["int: merchant_normalized"]
        NORM --> RULES["int: rule_categorized<br/>+ merchant memory"]
    end
    ML["ML categoriser<br/>TF-IDF + LogisticRegression<br/>merchant-grouped CV"]
    subgraph DBT2["dbt phase 2"]
        CAT["int: categorized<br/>(precedence + lineage)"] --> FCT["marts: fct_transactions<br/>(contract)"]
        FCT --> AGG["monthly spend · cashflow<br/>recurring charges"]
        FCT --> ANOM["anomalies<br/>robust-z · duplicates · new merchant"]
    end
    API --> LAND --> RAW --> STG
    RULES --> ML --> CAT
    RULES --> CAT
    AGG --> DASH["Streamlit"]
    ANOM --> DASH
    FCT --> EVAL["Evaluation vs ground truth"]
```

## Decision log

| Area | Decision | Why | Trade-off / what I'd do at scale |
|---|---|---|---|
| Data source | Deterministic synthetic generator + **mock of Plaid's `/transactions/sync`** | No real credentials (by design). Copying Plaid's cursor/CDC semantics makes the hard parts real: pending→posted, late enrichment, removals. Hidden ground truth enables honest evaluation. | Swapping in `plaid-python` sandbox is a constructor change behind the `BankClient` protocol (`pipelines/ledgerflow/ingestion/bank_api.py`). Plaid sandbox data is too clean to show categorisation or anomaly work, so I didn't use it. |
| Ingestion | Batch pull, **land JSON first, then load** in one transaction | Replayable (`replay_landing`), auditable (`raw.ingestion_audit`), and a crash can't advance the cursor past unloaded data. | At scale: land to object storage (S3/ADLS), load with `COPY`/Snowpipe; same contract. |
| Idempotency | `event_id = sha256(event_type, payload)` + `ON CONFLICT DO NOTHING` | Re-syncs and replays are no-ops. CI asserts a re-run inserts **0** rows. | Hash collisions are astronomically unlikely; a provider event id would be preferable if offered. |
| Warehouse | **DuckDB** (file) | Zero-credential, runs identically on a laptop and in CI, columnar and fast enough for 10⁵–10⁷ rows. | Single writer, so Dagster uses the in-process executor. A `snowflake` profile target is included; models use portable SQL, but I haven't run them on Snowflake (no account available here). Postgres/Supabase was rejected because it adds a network dependency with no analytical upside at this size. |
| Transformation | **dbt-core** + dbt-duckdb, `dbt_utils` | Lineage, tests, docs, contracts: the industry standard and my day-job stack. | — |
| Layering | staging (views) → intermediate (tables) → marts (tables) | Staging = 1:1 typing/renaming only; intermediate = business logic, reusable; marts = consumer-facing, contract-enforced. | — |
| CDC handling | `int_transactions__current_state`: latest event wins by provider sequence; `removed` drops the row; posted rows also suppress their pending parent defensively | Real feeds occasionally omit the `removed` for a pending txn; double-counting spend is the worst failure mode in personal finance. Covered by dbt unit tests. | — |
| Materialisation | `fct_transactions` is a **full-rebuild table, not incremental** | CDC `modified`/`removed` events can hit any historical row, so append-only incremental would silently keep deleted transactions. Full rebuild of ~17k rows takes < 1 s. | At scale: `incremental` with `delete+insert` keyed on `transaction_id`, a lookback window on `transaction_date`, and soft deletes propagated from the raw event stream. |
| Categorisation | Layered precedence with `category_source` lineage on every row | Each layer is cheaper and more precise than the next; lineage makes the ML's real contribution auditable (shown in dashboard). | — |
| Rules | Regex rules in a **seed** (`category_rules.csv`), priority-ordered | Analysts change categorisation by PR to a CSV, with tests (`relationships` to `categories`). | Deliberately covers only chain merchants, the realistic gap. |
| Merchant memory | User labels propagate to the same `merchant_key` when ≥ 60 % of that merchant's labels agree | "Label once, categorise forever." In experiments it resolved 256 of 531 rule-uncovered transactions at **99 %** accuracy, before any ML. | Agreement threshold guards against one bad label. |
| ML model | TF-IDF char n-grams (2–5) on merchant + word n-grams on descriptor + log-amount + channel/account one-hots → **LogisticRegression** | Char n-grams survive `SQ *` prefixes, store numbers and truncation; linear models are fast, calibrated-ish, and explainable via coefficients. Fits in seconds. | `class_weight=None` beat `"balanced"` in grouped CV. A small transformer would likely help unseen merchants; not worth the dependency here. |
| ML training signal | gold = user labels (weight 1.0); silver = rule + memory labels (weight 0.5) | Weak supervision multiplies the training set while keeping humans authoritative. | — |
| ML evaluation | **GroupKFold by `merchant_key`**, scored on gold labels only; baseline = majority class | A random split leaks merchant identity and inflates accuracy. The real question is "can it categorise a shop it has never seen?" | Reported: overall, macro-F1, baseline, cold-start (no rule, unseen merchant), and accuracy/coverage above the confidence threshold. |
| Confidence gate | Predictions below 0.55 → `Uncategorized` (review queue) | Wrong categories are worse than missing ones in a budget. A dbt test fails the build if > 5 % of outflows are unresolved. | Threshold is a dbt var plus an env var. |
| Anomaly detection | Statistical, in SQL (dbt): **robust z-score** (median/MAD of log-amount, merchant baseline else category), **duplicate charge** (same account/merchant/amount ≤ 2 days), **large first-time merchant** (> 3× trailing p90 of all variable spend) | Explainable: every flag carries a human-readable `reason`. Log space because spend is lognormal; MAD so one spike can't mask the next. Consensus (robust-z AND IQR fence AND ≥ $25 excess) killed most false positives. | Isolation Forest was considered; rejected because an unexplainable "anomaly score" is useless to a person reading their statement. |
| Recurring charges | Cadence from median inter-charge gap; fixed-price detection; latest price change | Surfaces subscription price hikes (Netflix +16 %, NYT promo ending) and the next expected charge. | — |
| Orchestration | **Dagster** software-defined assets (`orchestration/definitions.py`) **and** a dependency-free CLI (`ledgerflow run`) over the same functions | Dagster gives asset lineage across Python and dbt (dagster-dbt), a schedule, and run metadata (model metrics on the ML asset). The CLI keeps CI simple and fast. | Airflow was rejected: task-centric, heavier to run locally, and weaker dbt lineage integration. A scheduled GitHub Action (`nightly.yml`) is the "production" trigger here, since there's no always-on Dagster daemon. |
| CI/CD | Lint (ruff, sqlfluff + dbt templater) → unit tests → full pipeline + idempotency check + e2e tests → deploy dbt docs to Pages on `main` | Every PR proves the whole system still works and the quality gates hold. | Pages deploy is gated on repo var `ENABLE_PAGES` (one-click enablement needed). Next step: slim CI with `state:modified+` against the main manifest. |
| Infra-as-code | **None** | Nothing to provision: DuckDB is a file and CI is serverless. Terraform for a Snowflake trial would be IaC theatre. | With Snowflake: Terraform (`Snowflake-Labs/snowflake` provider) for warehouse/db/roles/grants and key-pair auth for a CI service user. |
| Dashboard | Streamlit reading marts **read-only**; every number comes from a mart | Functional over pretty (per brief). Declared as a dbt **exposure** so lineage covers consumers. | — |

## Data model

| Layer | Model | Grain | Notes |
|---|---|---|---|
| staging | `stg_bank__transaction_events` | event | type casting; **sign flip** (Plaid: positive = outflow) happens once, here |
| | `stg_bank__accounts`, `stg_user__category_labels`, `stg_ml__category_predictions` | 1:1 with source | |
| intermediate | `int_transactions__current_state` | transaction | CDC merge |
| | `int_transactions__merchant_normalized` | transaction | `normalize_merchant()` macro strips debit wrappers, processor prefixes, store numbers, city/state |
| | `int_merchant_label_memory` | merchant | modal user label per merchant with an agreement threshold |
| | `int_transactions__rule_categorized` | transaction | rules + labels + memory; **ML feature table** |
| | `int_transactions__categorized` | transaction | final category + `category_source` |
| marts/core | `fct_transactions` (contract) · `dim_accounts` · `dim_categories` · `dim_merchants` · `dim_date` | | star schema |
| marts/finance | `fct_monthly_category_spend` · `fct_monthly_cashflow` · `fct_recurring_charges` | month×category · month · merchant | zero-filled months, budget variance, MoM, savings rate |
| marts/anomalies | `fct_transaction_anomalies` · `fct_monthly_spend_anomalies` | (txn, detector) · month×category | every row has a `reason` |

### Data quality gates (all run on every build)

* **Generic tests:** unique / not_null / accepted_values / relationships on every key, plus
  `dbt_utils.accepted_range` (ML confidence), `expression_is_true`, and
  `unique_combination_of_columns`.
* **Singular tests (business invariants):**
  * `assert_internal_transfers_balance`: card-payment and savings-sweep legs net to $0 per month.
  * `assert_fct_reconciles_to_current_state`: no rows or dollars lost between CDC merge and the fact table.
  * `assert_no_removed_transactions_in_fct`: CDC deletes are honoured.
  * `assert_categorization_coverage`: SLA, unresolved outflows ≤ 5 %.
  * `assert_anomalies_are_outflows`.
* **Unit tests (dbt ≥ 1.8):** merchant normalisation, CDC merge, modification precedence,
  category precedence, merchant-memory agreement.
* **Contract** on `fct_transactions` (names + types enforced at build).
* **Source freshness** on `_loaded_at` (warn 2 days, error 7 days).

## Two-phase build (why the ML sits in the middle of dbt)

The model needs dbt's cleaned features, and dbt's final category needs the model's
predictions. Instead of a dbt Python model (which would hide training inside a transform and
couple model lifecycle to `dbt run`), the build runs in two phases:

1. `dbt build --select +int_transactions__rule_categorized resource_type:seed --indirect-selection buildable`
2. `ledgerflow.ml.categorizer.train_and_predict()` writes `raw.ml_category_predictions` (+ a row in `raw.ml_model_runs`)
3. `dbt build --select source:ml+ path:models/marts`

Dagster derives the same split automatically: the ML asset depends on
`intermediate/int_transactions__rule_categorized` and feeds the `ml.category_predictions`
dbt source, so the dbt multi-asset is subset into two steps (verified: `ledgerflow_dbt`,
`ml__category_predictions`, `ledgerflow_dbt_2`).

## Synthetic data: what's realistic on purpose

* 3 accounts (checking, credit card, savings); bi-weekly payroll with raises; rent with a lease renewal.
* ~95 transactions/month: chains plus a long tail of local merchants with noisy descriptors
  (`SQ *`, `TST*`, `POS DEBIT`, `CHECKCARD 0314`, store numbers, city/state).
* 35 % of card transactions arrive as **pending** first and post 1–3 days later; dining tips
  change the amount between pending and posted.
* 3 % receive late **`modified`** events (merchant enrichment back-filled).
* Refunds, Venmo P2P, ATM fees, an annual card fee, seasonal utilities, December shopping.
* Subscription **price changes** (Netflix, Comcast, NYT promo ending) and a new subscription.
* **34 injected anomalies:** 14 amount spikes (6–15×), 12 duplicate charges, 8 large first-time merchants.
* **User labels:** 10 % of chain transactions, 35 % of local-merchant ones (apps prompt users
  for what they can't categorise), with 2 % label noise.

## Assumptions

* One user and one institution; USD only.
* Ground truth is used **only** by `ledgerflow.evaluation`. It never enters the warehouse or training.
* Default window: 2024-11-01 → 2026-10-31 (24 months), seed 42. Results across seeds 7, 42 and 2024 are in the README.
* The "nightly" GitHub Action simulates two days of syncs, since there is no persistent warehouse between runs.

## Known limitations

* DuckDB single-writer: the dashboard must not be open with a write lock while the pipeline runs (it opens read-only, so this is fine in practice).
* The Snowflake profile target compiles but hasn't been executed against a live account.
* Anomaly precision falls as volume grows at a fixed anomaly count (10× volume: recall 94 %, precision 58 %). Per-user threshold tuning or a feedback loop ("not an anomaly" labels) is the next lever.
* No dependency lock file yet (lower-bounded pins only); a `uv.lock` would make CI fully reproducible.
