"""Full pipeline against a throwaway DuckDB file: generate -> ingest -> dbt -> ML -> dbt -> eval."""

from __future__ import annotations

import duckdb
import pytest

from ledgerflow.pipeline import run_pipeline
from tests.conftest import SMALL

pytestmark = pytest.mark.e2e


@pytest.fixture(scope="module")
def pipeline_result(tmp_path_factory):
    from tests.conftest import make_paths

    paths = make_paths(tmp_path_factory.mktemp("e2e"))
    result = run_pipeline(paths, SMALL)
    return paths, result


def test_all_stages_succeed(pipeline_result):
    _, result = pipeline_result
    assert all(s["status"] == "success" for s in result["stages"].values())
    for phase in ("dbt_phase_1", "dbt_phase_2"):
        statuses = result["stages"][phase]["statuses"]
        assert set(statuses) <= {"success", "pass", "no-op"}, statuses  # no-op = exposure


def test_marts_are_populated(pipeline_result):
    paths, _ = pipeline_result
    with duckdb.connect(str(paths.warehouse)) as con:  # dbt-duckdb holds a rw handle
        for table in (
            "fct_transactions",
            "fct_monthly_category_spend",
            "fct_monthly_cashflow",
            "fct_recurring_charges",
            "dim_merchants",
        ):
            assert con.execute(f"select count(*) from marts.{table}").fetchone()[0] > 0, table
        netflix = con.execute(
            "select has_price_change, price_change_date from marts.fct_recurring_charges "
            "where merchant_key = 'NETFLIX COM'"
        ).fetchone()
        assert netflix is not None and netflix[0] and str(netflix[1]).startswith("2025-04"), (
            "Netflix price hike (Apr 2025) should be detected"
        )


def test_quality_thresholds(pipeline_result):
    _, result = pipeline_result
    ev = result["stages"]["evaluate"]
    assert ev["categorization"]["overall_accuracy"] > 0.9
    assert ev["anomalies"]["recall"] >= 0.7
    assert ev["anomalies"]["precision"] >= 0.5
