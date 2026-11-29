"""Offline evaluation of the whole system against the generator's hidden ground truth.

This is the number that matters for a pipeline (not just the model): after rules + ML +
user labels, how many transactions end up in the right category, and how many injected
anomalies do the detectors actually catch -- at what precision?
"""

from __future__ import annotations

import json
from datetime import UTC, datetime

import duckdb
import pandas as pd

from ledgerflow.config import Paths

# Which detector is "supposed" to catch each injected anomaly type.
EXPECTED_DETECTOR = {
    "amount_spike": "amount_outlier",
    "duplicate_charge": "duplicate_charge",
    "new_merchant_large": "new_merchant_large",
}


def evaluate_pipeline(paths: Paths) -> dict:
    truth = pd.read_csv(paths.ground_truth, keep_default_na=False)
    # Not read_only: dbt-duckdb may still hold a read-write handle in this process, and DuckDB
    # rejects a second in-process handle with a different config.
    with duckdb.connect(str(paths.warehouse)) as con:
        fct = con.execute(
            "select transaction_id, category, category_source from marts.fct_transactions"
        ).df()
        anomalies = con.execute(
            "select transaction_id, anomaly_type, related_transaction_id from marts.fct_transaction_anomalies"
        ).df()
        model_meta = con.execute(
            "select model_version, metrics from raw.ml_model_runs order by trained_at desc limit 1"
        ).fetchone()

    report: dict = {"evaluated_at": datetime.now(UTC).isoformat(timespec="seconds")}

    # ---- categorisation, end to end -------------------------------------------------
    merged = fct.merge(truth[["transaction_id", "true_category"]], on="transaction_id", how="left")
    report["coverage"] = {
        "transactions_in_fact": len(fct),
        "matched_to_truth": int(merged["true_category"].notna().sum()),
    }
    merged = merged[merged["true_category"].notna()]
    merged["correct"] = merged["category"] == merged["true_category"]
    by_source = (
        merged.groupby("category_source")
        .agg(rows=("correct", "size"), accuracy=("correct", "mean"))
        .round(4)
        .reset_index()
    )
    report["categorization"] = {
        "overall_accuracy": round(float(merged["correct"].mean()), 4),
        "accuracy_excluding_user_labels": round(
            float(merged.loc[merged["category_source"] != "user", "correct"].mean()), 4
        ),
        "share_by_source": {
            r.category_source: round(r.rows / len(merged), 4) for r in by_source.itertuples()
        },
        "accuracy_by_source": {
            r.category_source: float(r.accuracy) for r in by_source.itertuples()
        },
    }

    # ---- anomalies ------------------------------------------------------------------
    injected = truth[truth["anomaly_type"] != ""]
    flagged_ids = set(anomalies["transaction_id"])
    # A duplicate pair is caught if either leg is flagged (ordering of same-day pairs is arbitrary).
    dup_pairs = set(anomalies["related_transaction_id"].dropna())
    per_type = {}
    for kind, detector in EXPECTED_DETECTOR.items():
        ids = set(injected.loc[injected["anomaly_type"] == kind, "transaction_id"])
        hits = ids & (flagged_ids | dup_pairs) if kind == "duplicate_charge" else ids & flagged_ids
        det_hits = set(anomalies.loc[anomalies["anomaly_type"] == detector, "transaction_id"])
        if kind == "duplicate_charge":
            det_hits |= set(
                anomalies.loc[anomalies["anomaly_type"] == detector, "related_transaction_id"]
            )
        per_type[kind] = {
            "injected": len(ids),
            "caught_any_detector": len(hits),
            "caught_by_expected_detector": len(ids & det_hits),
            "recall": round(len(hits) / len(ids), 4) if ids else None,
        }
    injected_ids = set(injected["transaction_id"])
    flagged_txns = flagged_ids
    true_pos = {t for t in flagged_txns if t in injected_ids}
    # Count a flagged duplicate whose *partner* is the injected copy as a true positive.
    dup_partner_tp = set(
        anomalies.loc[anomalies["related_transaction_id"].isin(injected_ids), "transaction_id"]
    )
    tp = true_pos | dup_partner_tp
    caught = sum(v["caught_any_detector"] for v in per_type.values())
    total = sum(v["injected"] for v in per_type.values())
    report["anomalies"] = {
        "flagged_transactions": len(flagged_txns),
        "injected": total,
        "recall": round(caught / total, 4) if total else None,
        "precision": round(len(tp) / len(flagged_txns), 4) if flagged_txns else None,
        "by_type": per_type,
    }
    if model_meta:
        report["model"] = {"model_version": model_meta[0], "cv_metrics": json.loads(model_meta[1])}

    out = paths.reports_dir / "pipeline_evaluation.json"
    out.write_text(json.dumps(report, indent=2), encoding="utf-8")
    return report
