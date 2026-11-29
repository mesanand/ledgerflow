"""Ledgerflow dashboard -- deliberately thin: every number comes from a dbt mart.

Run: ``streamlit run dashboard/app.py``
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import duckdb
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

DB_PATH = Path(
    os.environ.get(
        "LEDGERFLOW_DB_PATH",
        Path(__file__).resolve().parents[1] / "warehouse" / "ledgerflow.duckdb",
    )
)

st.set_page_config(page_title="Ledgerflow", layout="wide")


@st.cache_data(ttl=300)
def q(sql: str) -> pd.DataFrame:
    with duckdb.connect(str(DB_PATH), read_only=True) as con:
        return con.execute(sql).df()


if not DB_PATH.exists():
    st.error(f"Warehouse not found at {DB_PATH}. Run `ledgerflow run` first.")
    st.stop()

cashflow = q("select * from marts.fct_monthly_cashflow order by cashflow_month")
months = cashflow["cashflow_month"].dt.strftime("%Y-%m").tolist()

st.title("Ledgerflow · personal finance")
st.caption(
    "Synthetic data · DuckDB + dbt marts · rule + ML categorisation · statistical anomaly detection"
)

with st.sidebar:
    st.header("Filters")
    window = st.select_slider(
        "Window", options=months, value=(months[max(0, len(months) - 12)], months[-1])
    )
    lo, hi = (pd.Timestamp(f"{m}-01") for m in window)

cf = cashflow[(cashflow["cashflow_month"] >= lo) & (cashflow["cashflow_month"] <= hi)]
anoms = q("select * from marts.fct_transaction_anomalies order by transaction_date desc")
anoms_w = anoms[
    (anoms["transaction_date"] >= lo) & (anoms["transaction_date"] < hi + pd.offsets.MonthBegin(1))
]

k1, k2, k3, k4, k5 = st.columns(5)
k1.metric("Income", f"${cf['income'].sum():,.0f}")
k2.metric("Spend", f"${cf['net_spend'].sum():,.0f}")
k3.metric("Net cashflow", f"${cf['net_cashflow'].sum():,.0f}")
k4.metric("Savings rate", f"{cf['net_cashflow'].sum() / max(cf['income'].sum(), 1):.1%}")
k5.metric("Anomalies flagged", f"{anoms_w['transaction_id'].nunique()}")

# Deep-linkable tabs: ?view=anomalies opens that tab first (Streamlit selects the first tab).
TAB_LABELS = {
    "spending": "Spending",
    "anomalies": "Anomalies",
    "recurring": "Subscriptions & bills",
    "quality": "Data & model quality",
}
view = st.query_params.get("view", "spending")
order = [view, *(k for k in TAB_LABELS if k != view)] if view in TAB_LABELS else list(TAB_LABELS)
tabs = dict(zip(order, st.tabs([TAB_LABELS[k] for k in order]), strict=True))
tab_overview, tab_anoms, tab_recurring, tab_quality = (tabs[k] for k in TAB_LABELS)

with tab_overview:
    fig = go.Figure()
    fig.add_bar(x=cf["cashflow_month"], y=cf["income"], name="Income")
    fig.add_bar(x=cf["cashflow_month"], y=cf["net_spend"], name="Spend")
    fig.add_scatter(
        x=cf["cashflow_month"],
        y=cf["savings_rate"],
        name="Savings rate",
        yaxis="y2",
        mode="lines+markers",
    )
    fig.update_layout(
        barmode="group",
        height=360,
        margin=dict(t=30, b=10),
        yaxis=dict(title="USD"),
        yaxis2=dict(title="Savings rate", overlaying="y", side="right", tickformat=".0%"),
        legend=dict(orientation="h", y=1.1),
    )
    st.subheader("Monthly cashflow")
    st.plotly_chart(fig, use_container_width=True)

    spend = q("select * from marts.fct_monthly_category_spend")
    spend_w = spend[
        (spend["spend_month"] >= lo) & (spend["spend_month"] <= hi) & (spend["net_spend"] != 0)
    ]
    c1, c2 = st.columns([3, 2])
    with c1:
        st.subheader("Spend by category")
        st.plotly_chart(
            px.bar(
                spend_w, x="spend_month", y="net_spend", color="category", height=380
            ).update_layout(margin=dict(t=10, b=10)),
            use_container_width=True,
        )
    with c2:
        last = spend[spend["spend_month"] == hi].sort_values("net_spend", ascending=False)
        st.subheader(f"Budget vs actual · {hi:%b %Y}")
        st.dataframe(
            last[
                ["category", "net_spend", "monthly_budget", "budget_variance", "mom_change"]
            ].query("net_spend != 0 or monthly_budget > 0"),
            hide_index=True,
            use_container_width=True,
            column_config={
                c: st.column_config.NumberColumn(format="$%.0f")
                for c in ["net_spend", "monthly_budget", "budget_variance", "mom_change"]
            },
        )

with tab_anoms:
    st.subheader("Flagged transactions")
    types = st.multiselect(
        "Detector",
        sorted(anoms["anomaly_type"].unique()),
        default=sorted(anoms["anomaly_type"].unique()),
    )
    st.dataframe(
        anoms_w[anoms_w["anomaly_type"].isin(types)][
            [
                "transaction_date",
                "merchant_name",
                "category",
                "spend_amount",
                "anomaly_type",
                "severity",
                "anomaly_score",
                "reason",
            ]
        ],
        hide_index=True,
        use_container_width=True,
        column_config={"spend_amount": st.column_config.NumberColumn(format="$%.2f")},
    )
    st.subheader("Category-month spikes")
    st.dataframe(
        q(
            "select spend_month, category, net_spend, trailing_mean, z_score, reason "
            "from marts.fct_monthly_spend_anomalies order by spend_month desc"
        ),
        hide_index=True,
        use_container_width=True,
    )

with tab_recurring:
    rec = q("select * from marts.fct_recurring_charges order by monthly_equivalent_cost desc")
    a, b = st.columns(2)
    a.metric("Recurring commitments / month", f"${rec['monthly_equivalent_cost'].sum():,.0f}")
    b.metric("Subscriptions with price changes", int(rec["has_price_change"].sum()))
    st.dataframe(
        rec[
            [
                "merchant_name",
                "category",
                "cadence",
                "last_amount",
                "monthly_equivalent_cost",
                "price_before_change",
                "price_after_change",
                "price_change_pct",
                "price_change_date",
                "next_expected_date",
            ]
        ],
        hide_index=True,
        use_container_width=True,
    )

with tab_quality:
    src = q("""select category_source, count(*) as n from marts.fct_transactions
               where not is_transfer group by 1 order by n desc""")
    c1, c2 = st.columns(2)
    with c1:
        st.subheader("Where categories come from")
        st.plotly_chart(
            px.pie(src, names="category_source", values="n", hole=0.5, height=300).update_layout(
                margin=dict(t=10, b=10)
            ),
            use_container_width=True,
        )
    with c2:
        st.subheader("Categoriser (merchant-grouped CV)")
        runs = q(
            "select model_version, trained_at, train_rows, metrics from raw.ml_model_runs order by trained_at desc limit 1"
        )
        if len(runs):
            m = json.loads(runs.iloc[0]["metrics"])
            st.write(
                f"Model `{runs.iloc[0]['model_version']}` · {runs.iloc[0]['train_rows']} training rows"
            )
            st.table(
                pd.DataFrame(
                    {
                        "metric": [
                            "Accuracy (unseen merchants)",
                            "Macro-F1",
                            "Majority baseline accuracy",
                            "Accuracy: unseen merchant, no rule (cold start)",
                            f"Accuracy at conf >= {m.get('threshold')}",
                            "Coverage at threshold",
                        ],
                        "value": [
                            m.get("accuracy"),
                            m.get("macro_f1"),
                            m.get("baseline_accuracy"),
                            m.get("longtail_accuracy"),
                            m.get("accuracy_at_threshold"),
                            m.get("coverage_at_threshold"),
                        ],
                    }
                )
            )
    st.subheader("Recent ingestion runs")
    st.dataframe(
        q(
            "select sync_batch_id, finished_at, pages, events_received, events_inserted, added, modified, "
            "removed, status from raw.ingestion_audit order by finished_at desc limit 10"
        ),
        hide_index=True,
        use_container_width=True,
    )
