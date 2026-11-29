from __future__ import annotations

import numpy as np
import pandas as pd

from ledgerflow.ml.categorizer import build_pipeline, evaluate, prepare


def _frame(n_per_merchant: int = 12, seed: int = 0) -> pd.DataFrame:
    """Tiny synthetic feature table: category is recoverable from merchant tokens."""
    rng = np.random.default_rng(seed)
    spec = {
        "Dining": ["{} PIZZA", "{} TAQUERIA", "{} SUSHI", "{} RAMEN", "{} GRILL"],
        "Coffee": ["{} COFFEE", "{} ROASTERS", "{} ESPRESSO BAR", "{} COFFEE HOUSE", "{} CAFE"],
        "Groceries": ["{} MARKET", "{} GROCERY", "{} FOODS", "{} PRODUCE", "{} BODEGA"],
    }
    words = ["BLUE", "GOLDEN", "MAPLE", "UNION", "RIVER", "STONE", "LUCKY", "BEACON"]
    amounts = {"Dining": 40, "Coffee": 6, "Groceries": 55}
    rows = []
    for cat, templates in spec.items():
        for t in templates:
            for w in words:
                key = t.format(w)
                for _ in range(n_per_merchant // len(words) + 1):
                    labelled = rng.random() < 0.5
                    rows.append(
                        {
                            "transaction_id": f"{key}-{len(rows)}",
                            "merchant_key": key,
                            "raw_description": f"SQ *{key} BOSTON MA",
                            "amount": -float(rng.lognormal(np.log(amounts[cat]), 0.3)),
                            "flow_direction": "outflow",
                            "payment_channel": "in store",
                            "account_type": "credit",
                            "user_category": cat if labelled else None,
                            "rule_category": None,
                            "true": cat,
                        }
                    )
    return pd.DataFrame(rows)


def test_prepare_assigns_label_sources():
    df = prepare(
        pd.DataFrame(
            [
                {
                    "transaction_id": "a",
                    "merchant_key": "X",
                    "raw_description": "X",
                    "amount": -1,
                    "flow_direction": "outflow",
                    "payment_channel": "online",
                    "account_type": "credit",
                    "user_category": "Dining",
                    "rule_category": "Coffee",
                },
                {
                    "transaction_id": "b",
                    "merchant_key": "Y",
                    "raw_description": "Y",
                    "amount": -1,
                    "flow_direction": "outflow",
                    "payment_channel": "online",
                    "account_type": "credit",
                    "user_category": None,
                    "rule_category": "Coffee",
                },
                {
                    "transaction_id": "c",
                    "merchant_key": "Z",
                    "raw_description": "Z",
                    "amount": -1,
                    "flow_direction": "outflow",
                    "payment_channel": None,
                    "account_type": "credit",
                    "user_category": None,
                    "rule_category": None,
                },
            ]
        )
    )
    assert df["label"].tolist()[:2] == ["Dining", "Coffee"]
    assert df["label_source"].tolist()[:2] == ["gold", "silver"]
    assert pd.isna(df.loc[2, "label_source"])
    assert df["weight"].tolist()[:2] == [1.0, 0.5]
    assert df.loc[2, "payment_channel"] == ""


def test_model_generalises_to_unseen_merchants_and_beats_baseline():
    df = prepare(_frame())
    report = evaluate(df, n_splits=4, threshold=0.5)
    assert report.accuracy > 0.85
    assert report.accuracy > report.baseline_accuracy + 0.3
    assert 0 < report.coverage_at_threshold <= 1


def test_pipeline_predicts_probabilities_for_every_row():
    df = prepare(_frame())
    train = df[df["label"].notna()]
    model = build_pipeline().fit(train, train["label"])
    proba = model.predict_proba(df)
    assert proba.shape == (len(df), 3)
    np.testing.assert_allclose(proba.sum(1), 1.0, rtol=1e-6)
    unseen = df.iloc[:1].assign(
        merchant_key="NEVER SEEN ESPRESSO BAR",
        raw_description="SQ *NEVER SEEN ESPRESSO BAR BOSTON MA",
        amount=-5.5,
    )
    assert model.predict(unseen)[0] == "Coffee"
