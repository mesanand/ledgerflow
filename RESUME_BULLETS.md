# Resume bullets

Every number below comes from `ledgerflow run` output (`reports/pipeline_evaluation.json`,
snapshots in `docs/results/`) and is reproducible with one command. Ranges are across 3 random
seeds; the defaults use seed 42.

## Primary (pick 2–3)

**Ledgerflow — Personal Finance ELT Pipeline** · Python, dbt, DuckDB, Dagster, scikit-learn, GitHub Actions · github.com/mesanand/ledgerflow

- Built an end-to-end ELT pipeline that ingests a Plaid-style CDC transaction feed (pending→posted, modifications, deletions) into DuckDB and models it in dbt across staging/intermediate/mart layers, enforced by **98 automated dbt tests** (incl. unit tests and a model contract); the full rebuild runs in **~13 s** and stays idempotent (a re-sync loads 0 duplicate events).
- Designed a layered categorization engine (seed-driven regex rules → user-label "merchant memory" → TF-IDF + logistic-regression model with a confidence gate) that reached **97–98% end-to-end accuracy** with **≤2.5%** of transactions routed to manual review. Validated the model with merchant-grouped cross-validation: **72–83%** accuracy on never-seen merchants vs. an 11–22% baseline.
- Engineered three explainable SQL anomaly detectors (MAD-based robust z-score, duplicate charge, large first-time merchant) that caught **82–94%** of injected fraud and billing errors at **72–87%** precision. Orchestrated everything as Dagster assets and shipped it with CI/CD (ruff, sqlfluff, pytest, e2e quality gates, dbt docs deploy).

## Alternates (swap in for a specific role)

- *Data engineering emphasis:* Implemented exactly-once-style ingestion with a replayable JSON landing zone, content-hashed primary keys and atomic cursor commits, verified by fault-injection tests that simulate a provider outage mid-sync.
- *Analytics engineering emphasis:* Built finance marts for monthly spend vs. budget, cashflow and savings rate, and recurring-charge detection that surfaces subscription price hikes and next expected charge dates, all exposed to a Streamlit dashboard through a dbt exposure.
- *ML emphasis:* Combined weak supervision (rule- and memory-derived silver labels, weighted 0.5) with sparse user labels to train a categorizer; avoided merchant-identity leakage by evaluating with GroupKFold, and selected hyperparameters against that honest split.
- *Scale/perf emphasis:* Benchmarked the pipeline at 10× volume (16.8k transactions, 28.9k CDC events) end to end in 95 s on a laptop; categorization accuracy rose to 99.5% as label volume grew.

## Interview talking points

1. **Why not an incremental fact table?** CDC deletes can touch any historical row, so append-only incremental silently keeps deleted transactions. Full rebuild costs under 1 s here; at scale, use delete+insert with a lookback window and soft deletes.
2. **Why grouped CV?** A random split leaks merchant identity: the same model scores 96% on a random split vs 57% grouped by merchant (seed 42). The gap is memorisation, and grouping answers the production question.
3. **Why statistical anomalies instead of Isolation Forest?** Every flag needs a sentence a human can verify ("$655.12 is 7.2 robust SDs above the Harbor Bowling median"). Requiring consensus between robust-z, the IQR fence and a $25 materiality floor cut false positives by more than half.
4. **Biggest bug found:** regenerating source data against an existing warehouse reused a stale sync cursor and silently skipped about 70% of events. Fixed with an environment reset plus a CI idempotency assertion. This is the kind of failure the reconciliation tests exist to catch.
