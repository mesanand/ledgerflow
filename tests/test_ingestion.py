from __future__ import annotations

from datetime import datetime

import duckdb
import pytest

from ledgerflow.ingestion.bank_api import MockBankAPI, _decode_cursor, _encode_cursor
from ledgerflow.ingestion.loader import (
    event_id_for,
    load_accounts,
    load_user_labels,
    replay_landing,
    sync_transactions,
)


def _client(paths, **kw):
    return MockBankAPI(paths.bank_event_log, paths.bank_accounts, **kw)


def _count(paths, sql="select count(*) from raw.bank_transaction_events"):
    with duckdb.connect(str(paths.warehouse)) as con:
        return con.execute(sql).fetchall()[0][0]


def test_cursor_roundtrip():
    assert _decode_cursor(_encode_cursor(1234)) == 1234
    assert _decode_cursor(None) == 0


def test_event_id_is_content_addressed():
    txn = {"transaction_id": "a", "amount": 1.0}
    assert event_id_for("added", txn) == event_id_for("added", dict(txn))
    assert event_id_for("added", txn) != event_id_for("modified", txn)


def test_full_sync_paginates_and_loads_everything(generated_paths, small_data):
    res = sync_transactions(_client(generated_paths), generated_paths, page_size=200)
    assert res.pages == -(-len(small_data.events) // 200)
    assert res.events_inserted == len(small_data.events)
    assert _count(generated_paths) == len(small_data.events)
    assert (
        len(list((generated_paths.landing_dir / "bank_api").glob("batch=*/page_*.json")))
        == res.pages
    )


def test_resync_is_idempotent(generated_paths, small_data):
    sync_transactions(_client(generated_paths), generated_paths)
    second = sync_transactions(_client(generated_paths), generated_paths)
    assert second.events_received == 0
    assert _count(generated_paths) == len(small_data.events)


def test_incremental_sync_picks_up_only_new_events(generated_paths, small_data):
    first = sync_transactions(_client(generated_paths, as_of=datetime(2025, 7, 1)), generated_paths)
    second = sync_transactions(_client(generated_paths), generated_paths)
    assert first.events_received > 0 and second.events_received > 0
    assert first.events_received + second.events_received == len(small_data.events)
    assert (
        _count(
            generated_paths, "select count(distinct sync_batch_id) from raw.bank_transaction_events"
        )
        == 2
    )


def test_failed_sync_does_not_advance_cursor(generated_paths, small_data):
    with pytest.raises(ConnectionError):
        sync_transactions(
            _client(generated_paths, fail_after_pages=2), generated_paths, page_size=100
        )
    # Nothing committed: no events, no cursor
    assert _count(generated_paths) == 0
    assert _count(generated_paths, "select count(*) from raw.sync_state") == 0
    # Recovery run loads everything exactly once
    sync_transactions(_client(generated_paths), generated_paths, page_size=100)
    assert _count(generated_paths) == len(small_data.events)


def test_replay_from_landing_is_idempotent(generated_paths, small_data):
    sync_transactions(_client(generated_paths), generated_paths)
    replay_landing(generated_paths)
    assert _count(generated_paths) == len(small_data.events)


def test_accounts_and_labels_load(generated_paths, small_data):
    assert load_accounts(_client(generated_paths), generated_paths) == 3
    assert load_user_labels(generated_paths) == len(small_data.user_labels)
    # Full refresh semantics: reloading does not duplicate
    load_user_labels(generated_paths)
    assert _count(generated_paths, "select count(*) from raw.user_category_labels") == len(
        small_data.user_labels
    )
