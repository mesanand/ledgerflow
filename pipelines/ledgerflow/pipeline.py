"""End-to-end pipeline: the single entry point used by the CLI, CI and tests.

Stages (each timed and recorded in ``reports/run_summary.json``)::

    generate -> extract/load -> dbt build (phase 1: staging + rules)
             -> ML categorise -> dbt build (phase 2: categorised + marts + tests)
             -> evaluate vs ground truth

Dagster (``orchestration/``) wires the same functions as software-defined assets; this
module is the dependency-free path so CI does not need a Dagster daemon.
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import time
from collections.abc import Callable
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime

from ledgerflow.config import Paths, get_paths
from ledgerflow.evaluation import evaluate_pipeline
from ledgerflow.generator.synthetic import GeneratorConfig, generate_to_disk
from ledgerflow.ingestion.bank_api import MockBankAPI
from ledgerflow.ingestion.loader import load_accounts, load_user_labels, sync_transactions
from ledgerflow.ml.categorizer import train_and_predict

log = logging.getLogger(__name__)

# Phase 1: everything the ML model needs as input. Seeds are included so multi-parent tests
# (relationships to `categories`) can run; "buildable" keeps tests whose parents aren't built yet
# (e.g. on ML outputs) out of phase 1.
PHASE_1_ARGS = [
    "--select",
    "+int_transactions__rule_categorized",
    "resource_type:seed",
    "--indirect-selection",
    "buildable",
]
# Phase 2: everything downstream of the ML predictions plus every mart.
PHASE_2_ARGS = ["--select", "source:ml+", "path:models/marts"]


class DbtError(RuntimeError):
    pass


def run_dbt(args: list[str], paths: Paths) -> dict:
    """Invoke dbt in-process (dbtRunner) and fail loudly on any error or test failure."""
    from dbt.cli.main import dbtRunner

    os.environ["LEDGERFLOW_DB_PATH"] = str(paths.warehouse)
    full = [*args, "--project-dir", str(paths.dbt_dir), "--profiles-dir", str(paths.dbt_dir)]
    res = dbtRunner().invoke(full)
    if not res.success:
        raise DbtError(f"dbt {' '.join(args)} failed: {res.exception or 'see dbt logs'}")
    summary: dict = {"command": " ".join(args)}
    results = getattr(res.result, "results", None)
    if results is not None:
        statuses: dict[str, int] = {}
        for r in results:
            statuses[str(r.status)] = statuses.get(str(r.status), 0) + 1
        summary["statuses"] = statuses
        summary["nodes"] = len(results)
    return summary


@dataclass
class RunSummary:
    started_at: str = field(default_factory=lambda: datetime.now().isoformat(timespec="seconds"))
    stages: dict[str, dict] = field(default_factory=dict)

    @contextmanager
    def stage(self, name: str):
        t0 = time.perf_counter()
        info: dict = {}
        try:
            yield info
            info["status"] = "success"
        except Exception as exc:
            info["status"] = "failed"
            info["error"] = str(exc)
            raise
        finally:
            info["seconds"] = round(time.perf_counter() - t0, 2)
            self.stages[name] = info
            log.info("stage %-14s %-7s %6.2fs", name, info.get("status"), info["seconds"])


def reset_environment(paths: Paths) -> None:
    """Regenerating the synthetic bank creates a *different* provider history, so the old
    warehouse (and its sync cursor) and landing files no longer describe it. Start clean."""
    for f in (paths.warehouse, paths.warehouse.with_suffix(paths.warehouse.suffix + ".wal")):
        f.unlink(missing_ok=True)
    shutil.rmtree(paths.landing_dir / "bank_api", ignore_errors=True)


def ensure_dbt_deps(paths: Paths) -> None:
    if not (paths.dbt_dir / "dbt_packages" / "dbt_utils").exists():
        run_dbt(["deps"], paths)


def run_pipeline(
    paths: Paths | None = None,
    generator_config: GeneratorConfig | None = None,
    regenerate: bool = True,
    as_of: datetime | None = None,
    docs: bool = False,
    on_stage: Callable[[str, dict], None] | None = None,
) -> dict:
    paths = paths or get_paths()
    summary = RunSummary()

    if regenerate or not paths.bank_event_log.exists():
        with summary.stage("generate") as info:
            reset_environment(paths)
            info.update(generate_to_disk(paths, generator_config))

    with summary.stage("extract_load") as info:
        client = MockBankAPI(paths.bank_event_log, paths.bank_accounts, as_of=as_of)
        info["accounts"] = load_accounts(client, paths)
        info.update(sync_transactions(client, paths).as_dict())
        info["user_labels"] = load_user_labels(paths)

    with summary.stage("dbt_phase_1") as info:
        ensure_dbt_deps(paths)
        info.update(run_dbt(["build", *PHASE_1_ARGS], paths))

    with summary.stage("ml_categorize") as info:
        info.update(train_and_predict(paths))

    with summary.stage("dbt_phase_2") as info:
        info.update(run_dbt(["build", *PHASE_2_ARGS], paths))

    with summary.stage("evaluate") as info:
        info.update(evaluate_pipeline(paths))

    if docs:
        with summary.stage("dbt_docs") as info:
            info.update(run_dbt(["docs", "generate", "--static"], paths))

    result = {
        "started_at": summary.started_at,
        "stages": summary.stages,
        "total_seconds": round(sum(s["seconds"] for s in summary.stages.values()), 2),
    }
    (paths.reports_dir / "run_summary.json").write_text(
        json.dumps(result, indent=2, default=str), encoding="utf-8"
    )
    if on_stage:
        for k, v in summary.stages.items():
            on_stage(k, v)
    return result
