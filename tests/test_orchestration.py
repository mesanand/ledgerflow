"""The Dagster code location loads and wires Python assets into the dbt lineage correctly."""

from __future__ import annotations

import importlib.util

import pytest

from ledgerflow.config import REPO_ROOT, get_paths

pytest.importorskip("dagster")
pytest.importorskip("dagster_dbt")


@pytest.fixture(scope="module")
def defs():
    paths = get_paths()
    if not (paths.dbt_dir / "target" / "manifest.json").exists():
        from ledgerflow.pipeline import ensure_dbt_deps, run_dbt

        ensure_dbt_deps(paths)
        run_dbt(["parse"], paths)
    spec = importlib.util.spec_from_file_location(
        "ledgerflow_defs", REPO_ROOT / "orchestration" / "definitions.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.defs


def _parents(defs, *key):
    from dagster import AssetKey

    graph = defs.resolve_asset_graph()
    return {p.to_user_string() for p in graph.get(AssetKey(list(key))).parent_keys}


def test_ml_asset_sits_between_dbt_phases(defs):
    assert _parents(defs, "ml", "category_predictions") == {
        "intermediate/int_transactions__rule_categorized"
    }
    assert "ml/category_predictions" in _parents(defs, "staging", "stg_ml__category_predictions")


def test_extract_load_feeds_dbt_sources(defs):
    assert "bank/transaction_events" in _parents(defs, "staging", "stg_bank__transaction_events")
    assert "user/category_labels" in _parents(defs, "staging", "stg_user__category_labels")


def test_evaluation_depends_on_marts(defs):
    assert _parents(defs, "pipeline_evaluation") == {
        "marts/fct_transactions",
        "marts/fct_transaction_anomalies",
    }


def test_daily_schedule_registered(defs):
    schedule = defs.resolve_schedule_def("daily_refresh_schedule")
    assert schedule.cron_schedule == "0 6 * * *"
