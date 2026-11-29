"""Transaction categoriser: the ML second pass behind the dbt rule engine.

Training signal
---------------
* **gold**   -- categories the user assigned by hand (``raw.user_category_labels``).
* **silver** -- categories from high-precision regex rules and from "merchant memory"
  (a user label propagated to the same merchant) -- weak supervision, down-weighted so a
  rule mistake can't dominate a human label.

Honest evaluation
-----------------
Merchants repeat, so a random split leaks: the model memorises "TRADER JOE S" and looks
brilliant. We use ``GroupKFold`` grouped by ``merchant_key``, so every test merchant is
*unseen* in training. That's the production question: "can it categorise a coffee shop it
has never seen?". We also score the slice that matters operationally -- transactions no rule
matched -- and compare against a majority-class baseline.
"""

from __future__ import annotations

import hashlib
import json
import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import joblib
import numpy as np
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.dummy import DummyClassifier
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, f1_score
from sklearn.model_selection import GroupKFold
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import FunctionTransformer, OneHotEncoder, StandardScaler

from ledgerflow.config import ML_CONFIDENCE_THRESHOLD, Paths

log = logging.getLogger(__name__)

FEATURE_QUERY = """
select
    transaction_id,
    merchant_key,
    raw_description,
    amount,
    flow_direction,
    payment_channel,
    account_type,
    user_category,
    rule_category,
    memory_category
from intermediate.int_transactions__rule_categorized
"""

SILVER_WEIGHT = 0.5
TEXT_COLS = ["merchant_key", "raw_description"]
CAT_COLS = ["flow_direction", "payment_channel", "account_type"]


def _log_abs_amount(x: pd.DataFrame) -> np.ndarray:
    return np.log1p(np.abs(x.to_numpy(dtype=float)))


def build_pipeline(C: float = 4.0) -> Pipeline:
    features = ColumnTransformer(
        [
            # char n-grams survive processor prefixes, store numbers and truncation
            (
                "merchant_chars",
                TfidfVectorizer(
                    analyzer="char_wb", ngram_range=(2, 5), min_df=2, sublinear_tf=True
                ),
                "merchant_key",
            ),
            (
                "desc_words",
                TfidfVectorizer(
                    analyzer="word",
                    token_pattern=r"(?u)\b[A-Za-z]{3,}\b",
                    ngram_range=(1, 2),
                    min_df=2,
                    sublinear_tf=True,
                ),
                "raw_description",
            ),
            (
                "amount",
                Pipeline(
                    [("log", FunctionTransformer(_log_abs_amount)), ("scale", StandardScaler())]
                ),
                ["amount"],
            ),
            ("context", OneHotEncoder(handle_unknown="ignore"), CAT_COLS),
        ],
        sparse_threshold=1.0,
    )
    # class_weight=None beat "balanced" in merchant-grouped CV (see ARCHITECTURE.md).
    clf = LogisticRegression(C=C, max_iter=3000)
    return Pipeline([("features", features), ("clf", clf)])


def prepare(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    for c in TEXT_COLS + CAT_COLS:
        df[c] = df[c].fillna("").astype(str)
    df["amount"] = df["amount"].astype(float)
    if "memory_category" not in df:
        df["memory_category"] = None
    df["label"] = df["user_category"].fillna(df["rule_category"]).fillna(df["memory_category"])
    df["label_source"] = np.where(
        df["user_category"].notna(), "gold", np.where(df["label"].notna(), "silver", None)
    )
    df["weight"] = np.where(df["label_source"] == "gold", 1.0, SILVER_WEIGHT)
    return df


@dataclass
class EvalReport:
    folds: int
    gold_rows: int
    silver_rows: int
    accuracy: float
    macro_f1: float
    baseline_accuracy: float
    baseline_macro_f1: float
    longtail_rows: int
    longtail_accuracy: float
    accuracy_at_threshold: float
    coverage_at_threshold: float
    threshold: float

    def as_dict(self) -> dict:
        return {k: (round(v, 4) if isinstance(v, float) else v) for k, v in self.__dict__.items()}


def evaluate(
    df: pd.DataFrame, n_splits: int = 5, threshold: float = ML_CONFIDENCE_THRESHOLD, C: float = 4.0
) -> EvalReport:
    """Merchant-grouped CV: test on gold labels of merchants never seen in training."""
    labelled = df[df["label"].notna()].reset_index(drop=True)
    gold_mask = (labelled["label_source"] == "gold").to_numpy()
    groups = labelled["merchant_key"].to_numpy()
    y_true, y_pred, y_base, conf, longtail = [], [], [], [], []
    splitter = GroupKFold(n_splits=n_splits)
    for train_idx, test_idx in splitter.split(labelled, labelled["label"], groups):
        test_idx = test_idx[gold_mask[test_idx]]  # score on human labels only
        if len(test_idx) == 0:
            continue
        train, test = labelled.iloc[train_idx], labelled.iloc[test_idx]
        model = build_pipeline(C).fit(
            train, train["label"], clf__sample_weight=train["weight"].to_numpy()
        )
        proba = model.predict_proba(test)
        y_true += test["label"].tolist()
        y_pred += model.classes_[proba.argmax(1)].tolist()
        conf += proba.max(1).tolist()
        # cold start: no rule matches and the merchant has never been labelled
        longtail += test["rule_category"].isna().tolist()
        base = DummyClassifier(strategy="most_frequent").fit(train, train["label"])
        y_base += base.predict(test).tolist()

    y_true_a, y_pred_a = np.array(y_true), np.array(y_pred)
    conf_a, lt = np.array(conf), np.array(longtail)
    confident = conf_a >= threshold
    return EvalReport(
        folds=n_splits,
        gold_rows=int(gold_mask.sum()),
        silver_rows=int((~gold_mask).sum()),
        accuracy=float(accuracy_score(y_true_a, y_pred_a)),
        macro_f1=float(f1_score(y_true_a, y_pred_a, average="macro", zero_division=0)),
        baseline_accuracy=float(accuracy_score(y_true_a, y_base)),
        baseline_macro_f1=float(f1_score(y_true_a, y_base, average="macro", zero_division=0)),
        longtail_rows=int(lt.sum()),
        longtail_accuracy=float(accuracy_score(y_true_a[lt], y_pred_a[lt]))
        if lt.any()
        else float("nan"),
        accuracy_at_threshold=float(accuracy_score(y_true_a[confident], y_pred_a[confident]))
        if confident.any()
        else float("nan"),
        coverage_at_threshold=float(confident.mean()),
        threshold=threshold,
    )


def _model_version(df: pd.DataFrame, C: float) -> str:
    h = hashlib.sha256()
    h.update(
        pd.util.hash_pandas_object(df[["transaction_id", "label"]], index=False)
        .to_numpy()
        .tobytes()
    )
    h.update(f"C={C}".encode())
    return "cat-" + h.hexdigest()[:10]


def train_and_predict(paths: Paths, C: float = 4.0, evaluate_model: bool = True) -> dict:
    """Train on gold+silver, score every transaction, write ``raw.ml_category_predictions``."""
    with duckdb.connect(str(paths.warehouse)) as con:
        df = prepare(con.execute(FEATURE_QUERY).df())

    report = evaluate(df, C=C) if evaluate_model else None
    train = df[df["label"].notna()]
    model = build_pipeline(C).fit(
        train, train["label"], clf__sample_weight=train["weight"].to_numpy()
    )
    proba = model.predict_proba(df)
    version = _model_version(train, C)
    now = datetime.now(UTC).replace(tzinfo=None)
    preds = pd.DataFrame(
        {
            "transaction_id": df["transaction_id"],
            "predicted_category": model.classes_[proba.argmax(1)],
            "confidence": proba.max(1).round(4),
            "model_version": version,
            "predicted_at": now,
        }
    )

    with duckdb.connect(str(paths.warehouse)) as con:
        con.execute("create schema if not exists raw")
        con.register("preds_df", preds)
        con.execute("create or replace table raw.ml_category_predictions as select * from preds_df")
        con.execute("""
            create table if not exists raw.ml_model_runs (
                model_version varchar, trained_at timestamp, train_rows integer,
                metrics json, params json)
        """)
        con.execute(
            "insert into raw.ml_model_runs values (?,?,?,?,?)",
            [
                version,
                now,
                len(train),
                json.dumps(report.as_dict() if report else {}),
                json.dumps(
                    {"C": C, "silver_weight": SILVER_WEIGHT, "threshold": ML_CONFIDENCE_THRESHOLD}
                ),
            ],
        )

    out_dir = paths.artifacts_dir / "categorizer"
    out_dir.mkdir(parents=True, exist_ok=True)
    joblib.dump(model, out_dir / "model.joblib")
    meta = {
        "model_version": version,
        "trained_at": now.isoformat(),
        "train_rows": len(train),
        "classes": model.classes_.tolist(),
        "evaluation": report.as_dict() if report else None,
    }
    (out_dir / "metadata.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    log.info("categorizer %s trained on %d rows; eval=%s", version, len(train), meta["evaluation"])
    return meta


def load_model(path: Path) -> Pipeline:
    return joblib.load(path)
