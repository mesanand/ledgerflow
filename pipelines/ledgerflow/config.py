"""Central path + runtime configuration.

Everything is overridable through environment variables so the same code runs locally,
in GitHub Actions, and under Dagster without edits.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]


def _path_from_env(var: str, default: Path) -> Path:
    value = os.environ.get(var)
    return Path(value).resolve() if value else default


@dataclass(frozen=True)
class Paths:
    root: Path = REPO_ROOT
    data_dir: Path = field(
        default_factory=lambda: _path_from_env("LEDGERFLOW_DATA_DIR", REPO_ROOT / "data")
    )
    warehouse: Path = field(
        default_factory=lambda: _path_from_env(
            "LEDGERFLOW_DB_PATH", REPO_ROOT / "warehouse" / "ledgerflow.duckdb"
        )
    )
    dbt_dir: Path = REPO_ROOT / "dbt"
    artifacts_dir: Path = field(
        default_factory=lambda: _path_from_env("LEDGERFLOW_ARTIFACTS_DIR", REPO_ROOT / "artifacts")
    )
    reports_dir: Path = field(
        default_factory=lambda: _path_from_env("LEDGERFLOW_REPORTS_DIR", REPO_ROOT / "reports")
    )

    # --- Simulated "bank side" (stands in for Plaid's servers; NOT part of our lake) ---
    @property
    def source_dir(self) -> Path:
        return self.data_dir / "source"

    @property
    def bank_event_log(self) -> Path:
        return self.source_dir / "bank_event_log.jsonl"

    @property
    def bank_accounts(self) -> Path:
        return self.source_dir / "bank_accounts.json"

    @property
    def ground_truth(self) -> Path:
        """Hidden labels the generator knows. Only used for offline evaluation."""
        return self.source_dir / "ground_truth.csv"

    # --- Our landing zone (immutable raw extracts, replayable) ---
    @property
    def landing_dir(self) -> Path:
        return self.data_dir / "landing"

    @property
    def user_labels(self) -> Path:
        return self.landing_dir / "user_labels" / "user_category_labels.csv"

    def ensure(self) -> Paths:
        for p in (
            self.source_dir,
            self.landing_dir,
            self.warehouse.parent,
            self.artifacts_dir,
            self.reports_dir,
        ):
            p.mkdir(parents=True, exist_ok=True)
        return self


DEFAULT_START = date(2024, 11, 1)
DEFAULT_END = date(2026, 10, 31)
ML_CONFIDENCE_THRESHOLD = float(os.environ.get("LEDGERFLOW_ML_THRESHOLD", "0.55"))


def get_paths() -> Paths:
    return Paths().ensure()
