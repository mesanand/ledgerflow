"""Dagster software-defined assets for Ledgerflow.

Run locally:  ``dagster dev -f orchestration/definitions.py``  (UI on :3000)

Asset graph (dbt models are expanded into individual assets by dagster-dbt)::

    bank/transaction_events, bank/accounts, user/category_labels   (Python: extract-load)
        -> stg_* -> int_* -> int_transactions__rule_categorized    (dbt)
        -> ml/category_predictions                                 (Python: sklearn)
        -> int_transactions__categorized -> marts                  (dbt)
        -> pipeline_evaluation                                     (Python: vs ground truth)

The ML asset sits *between* dbt models. Dagster handles this by subsetting the dbt
multi-asset into two steps -- the same two-phase build ``ledgerflow run`` does by hand.
The asset keys of the Python assets equal dbt's source keys (and dbt model keys are prefixed
by their schema), so lineage is a single graph.
"""

import os
import shutil
import sys
from pathlib import Path

from dagster import (
    AssetExecutionContext,
    AssetKey,
    AssetSpec,
    Definitions,
    MaterializeResult,
    ScheduleDefinition,
    asset,
    define_asset_job,
    in_process_executor,
    multi_asset,
)
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets

from ledgerflow.config import get_paths
from ledgerflow.evaluation import evaluate_pipeline
from ledgerflow.generator.synthetic import generate_to_disk
from ledgerflow.ingestion.bank_api import MockBankAPI
from ledgerflow.ingestion.loader import load_accounts, load_user_labels, sync_transactions
from ledgerflow.ml.categorizer import train_and_predict

PATHS = get_paths()
# Resolve dbt next to the running interpreter so an un-activated venv still works.
DBT_EXECUTABLE = shutil.which("dbt") or str(
    Path(sys.executable).parent / ("dbt.exe" if os.name == "nt" else "dbt")
)
os.environ.setdefault("LEDGERFLOW_DB_PATH", str(PATHS.warehouse))
dbt_project = DbtProject(project_dir=PATHS.dbt_dir, profiles_dir=PATHS.dbt_dir)
dbt_project.prepare_if_dev()


@multi_asset(
    specs=[
        AssetSpec(
            AssetKey(["bank", "transaction_events"]),
            group_name="extract_load",
            description="CDC events from the bank aggregator's /transactions/sync",
        ),
        AssetSpec(AssetKey(["bank", "accounts"]), group_name="extract_load"),
        AssetSpec(AssetKey(["user", "category_labels"]), group_name="extract_load"),
    ],
)
def bank_extract_load(context: AssetExecutionContext):
    if not PATHS.bank_event_log.exists():
        context.log.info("No simulated bank data found; generating it")
        generate_to_disk(PATHS)
    client = MockBankAPI(PATHS.bank_event_log, PATHS.bank_accounts)
    sync = sync_transactions(client, PATHS)
    yield MaterializeResult(
        asset_key=AssetKey(["bank", "transaction_events"]),
        metadata={
            "pages": sync.pages,
            "events_received": sync.events_received,
            "events_inserted": sync.events_inserted,
            **{f"n_{k}": v for k, v in sync.counts.items()},
        },
    )
    yield MaterializeResult(
        asset_key=AssetKey(["bank", "accounts"]),
        metadata={"accounts": load_accounts(client, PATHS)},
    )
    yield MaterializeResult(
        asset_key=AssetKey(["user", "category_labels"]),
        metadata={"labels": load_user_labels(PATHS)},
    )


@dbt_assets(manifest=dbt_project.manifest_path)
def ledgerflow_dbt(context: AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()


@asset(
    key=AssetKey(["ml", "category_predictions"]),
    deps=[AssetKey(["intermediate", "int_transactions__rule_categorized"])],
    group_name="ml",
    description="Merchant-grouped-CV-evaluated sklearn categoriser; scores every transaction.",
)
def ml_category_predictions(context: AssetExecutionContext) -> MaterializeResult:
    meta = train_and_predict(PATHS)
    ev = meta.get("evaluation") or {}
    return MaterializeResult(
        metadata={
            "model_version": meta["model_version"],
            "train_rows": meta["train_rows"],
            **{k: v for k, v in ev.items() if isinstance(v, int | float)},
        }
    )


@asset(
    deps=[
        AssetKey(["marts", "fct_transactions"]),
        AssetKey(["marts", "fct_transaction_anomalies"]),
    ],
    group_name="evaluation",
    description="Accuracy / precision / recall of the full pipeline against hidden ground truth.",
)
def pipeline_evaluation(context: AssetExecutionContext) -> MaterializeResult:
    report = evaluate_pipeline(PATHS)
    return MaterializeResult(
        metadata={
            "categorization_accuracy": report["categorization"]["overall_accuracy"],
            "anomaly_recall": report["anomalies"]["recall"],
            "anomaly_precision": report["anomalies"]["precision"],
        }
    )


# DuckDB is single-writer: run steps sequentially in one process. (On Snowflake/Postgres the
# default multiprocess executor would parallelise independent dbt and Python steps.)
daily_job = define_asset_job("daily_refresh", selection="*", executor_def=in_process_executor)

defs = Definitions(
    assets=[bank_extract_load, ledgerflow_dbt, ml_category_predictions, pipeline_evaluation],
    jobs=[daily_job],
    schedules=[
        ScheduleDefinition(
            name="daily_refresh_schedule",
            job=daily_job,
            cron_schedule="0 6 * * *",
            execution_timezone="America/New_York",
        )
    ],
    resources={
        "dbt": DbtCliResource(
            project_dir=dbt_project, profiles_dir=str(PATHS.dbt_dir), dbt_executable=DBT_EXECUTABLE
        )
    },
)
