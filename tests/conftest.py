from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

from ledgerflow.config import REPO_ROOT, Paths
from ledgerflow.generator.synthetic import GeneratorConfig, SyntheticBankGenerator, write_generated

SMALL = GeneratorConfig(
    seed=7,
    start_date=date(2025, 1, 1),
    end_date=date(2025, 12, 31),
    n_amount_spikes=5,
    n_duplicate_charges=4,
    n_new_merchant_large=3,
)


def make_paths(tmp: Path) -> Paths:
    return Paths(
        root=REPO_ROOT,
        data_dir=tmp / "data",
        warehouse=tmp / "wh" / "test.duckdb",
        artifacts_dir=tmp / "artifacts",
        reports_dir=tmp / "reports",
    ).ensure()


@pytest.fixture
def tmp_paths(tmp_path: Path) -> Paths:
    return make_paths(tmp_path)


@pytest.fixture(scope="session")
def small_data():
    return SyntheticBankGenerator(SMALL).generate()


@pytest.fixture
def generated_paths(tmp_paths: Paths, small_data) -> Paths:
    write_generated(small_data, tmp_paths)
    return tmp_paths
