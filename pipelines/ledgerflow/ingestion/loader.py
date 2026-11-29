"""Extract-Load: page through the bank API, land raw JSON, load DuckDB ``raw`` schema.

Guarantees
----------
* **Replayable**: every page is written to ``data/landing/bank_api/`` before loading.
* **Idempotent**: ``event_id`` is a content hash, loaded with ``INSERT ... ON CONFLICT DO
  NOTHING``; re-running a sync (or replaying landing files) never duplicates rows.
* **Atomic cursor**: events and the advanced cursor commit in one transaction, so a crash
  mid-sync leaves the cursor where it was and the next run re-pulls the same pages.
"""

from __future__ import annotations

import csv
import hashlib
import json
import logging
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pandas as pd

from ledgerflow.config import Paths
from ledgerflow.ingestion.bank_api import BankClient

log = logging.getLogger(__name__)

ITEM_ID = "northbank_item_01"

DDL = """
create schema if not exists raw;

create table if not exists raw.bank_transaction_events (
    event_id                varchar primary key,
    event_sequence          bigint not null,
    event_type              varchar not null,
    sync_batch_id           varchar not null,
    transaction_id          varchar not null,
    account_id              varchar,
    amount                  double,
    iso_currency_code       varchar,
    posted_date             varchar,
    authorized_date         varchar,
    raw_description         varchar,
    merchant_name           varchar,
    is_pending              boolean,
    pending_transaction_id  varchar,
    payment_channel         varchar,
    payload                 json,
    _extracted_at           timestamp not null,
    _loaded_at              timestamp not null
);

create table if not exists raw.bank_accounts (
    account_id     varchar primary key,
    name           varchar,
    official_name  varchar,
    type           varchar,
    subtype        varchar,
    mask           varchar,
    institution    varchar,
    _loaded_at     timestamp not null
);

create table if not exists raw.user_category_labels (
    transaction_id varchar,
    category       varchar,
    labeled_at     varchar,
    labeled_by     varchar,
    _loaded_at     timestamp not null
);

create table if not exists raw.sync_state (
    item_id     varchar primary key,
    cursor      varchar,
    updated_at  timestamp not null
);

create table if not exists raw.ingestion_audit (
    sync_batch_id     varchar primary key,
    started_at        timestamp,
    finished_at       timestamp,
    pages             integer,
    events_received   integer,
    events_inserted   integer,
    added             integer,
    modified          integer,
    removed           integer,
    cursor_before     varchar,
    cursor_after      varchar,
    status            varchar
);
"""


@dataclass
class SyncResult:
    sync_batch_id: str
    pages: int
    events_received: int
    events_inserted: int
    counts: dict[str, int]
    cursor_after: str | None

    def as_dict(self) -> dict:
        return self.__dict__.copy()


def event_id_for(event_type: str, txn: dict) -> str:
    """Content-addressed id: identical events from a replayed page hash identically."""
    canonical = json.dumps({"t": event_type, "txn": txn}, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()[:32]


EVENT_COLUMNS = [
    "event_id",
    "event_sequence",
    "event_type",
    "sync_batch_id",
    "transaction_id",
    "account_id",
    "amount",
    "iso_currency_code",
    "posted_date",
    "authorized_date",
    "raw_description",
    "merchant_name",
    "is_pending",
    "pending_transaction_id",
    "payment_channel",
    "payload",
    "_extracted_at",
    "_loaded_at",
]


def ensure_schema(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(DDL)


def _event_row(
    event_type: str, txn: dict, seq: int, batch_id: str, extracted_at: datetime, loaded_at: datetime
) -> tuple:
    return (
        event_id_for(event_type, txn),
        seq,
        event_type,
        batch_id,
        txn["transaction_id"],
        txn.get("account_id"),
        txn.get("amount"),
        txn.get("iso_currency_code"),
        txn.get("date"),
        txn.get("authorized_date"),
        txn.get("name"),
        txn.get("merchant_name"),
        txn.get("pending"),
        txn.get("pending_transaction_id"),
        txn.get("payment_channel"),
        json.dumps(txn),
        extracted_at,
        loaded_at,
    )


def _insert_events(con: duckdb.DuckDBPyConnection, rows: list[tuple]) -> int:
    """Set-based insert (one statement, not row-by-row); duplicates are skipped by PK."""
    if not rows:
        return 0
    df = pd.DataFrame(rows, columns=EVENT_COLUMNS).drop_duplicates("event_id")
    before = con.execute("select count(*) from raw.bank_transaction_events").fetchall()[0][0]
    con.register("incoming_events", df)
    try:
        con.execute(
            f"insert into raw.bank_transaction_events ({', '.join(EVENT_COLUMNS)}) "
            f"select {', '.join(EVENT_COLUMNS)} from incoming_events on conflict (event_id) do nothing"
        )
    finally:
        con.unregister("incoming_events")
    return con.execute("select count(*) from raw.bank_transaction_events").fetchall()[0][0] - before


def _get_cursor(con: duckdb.DuckDBPyConnection) -> str | None:
    row = con.execute("select cursor from raw.sync_state where item_id = ?", [ITEM_ID]).fetchall()
    return row[0][0] if row else None


def _now() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


def sync_transactions(client: BankClient, paths: Paths, page_size: int = 500) -> SyncResult:
    """Pull all new events since the stored cursor and load them atomically."""
    paths.ensure()
    batch_id = f"sync_{_now():%Y%m%dT%H%M%S}_{uuid.uuid4().hex[:6]}"
    started = _now()
    landing = paths.landing_dir / "bank_api" / f"batch={batch_id}"

    with duckdb.connect(str(paths.warehouse)) as con:
        ensure_schema(con)
        cursor_before = _get_cursor(con)
        cursor = cursor_before

        # 1) Extract every page to the landing zone first (no warehouse writes yet).
        pages: list[tuple[Path, list[tuple[str, dict]], str]] = []
        has_more = True
        while has_more:
            page = client.transactions_sync(cursor, count=page_size)
            if not page.ordered_events and not page.has_more:
                break
            landing.mkdir(parents=True, exist_ok=True)
            fp = landing / f"page_{len(pages) + 1:04d}.json"
            fp.write_text(
                json.dumps(
                    {
                        "added": page.added,
                        "modified": page.modified,
                        "removed": page.removed,
                        "next_cursor": page.next_cursor,
                        "has_more": page.has_more,
                        "ordered_events": page.ordered_events,
                    }
                ),
                encoding="utf-8",
            )
            pages.append((fp, page.ordered_events, page.next_cursor))
            cursor, has_more = page.next_cursor, page.has_more

        # 2) Load all pages + advance cursor in a single transaction.
        counts = {"added": 0, "modified": 0, "removed": 0}
        received = inserted = 0
        extracted_at, loaded_at = started, _now()
        con.execute("begin transaction")
        try:
            base_seq = con.execute(
                "select coalesce(max(event_sequence), 0) from raw.bank_transaction_events"
            ).fetchall()[0][0]
            rows = []
            for _, ordered, _ in pages:
                for event_type, txn in ordered:
                    received += 1
                    counts[event_type] += 1
                    rows.append(
                        _event_row(
                            event_type, txn, base_seq + received, batch_id, extracted_at, loaded_at
                        )
                    )
            inserted = _insert_events(con, rows)
            if cursor != cursor_before:
                con.execute(
                    "insert or replace into raw.sync_state values (?, ?, ?)",
                    [ITEM_ID, cursor, loaded_at],
                )
            con.execute(
                "insert into raw.ingestion_audit values (?,?,?,?,?,?,?,?,?,?,?,?)",
                [
                    batch_id,
                    started,
                    _now(),
                    len(pages),
                    received,
                    inserted,
                    counts["added"],
                    counts["modified"],
                    counts["removed"],
                    cursor_before,
                    cursor,
                    "success",
                ],
            )
            con.execute("commit")
        except Exception:
            con.execute("rollback")
            raise

    log.info("sync %s: %d pages, %d events (%d new)", batch_id, len(pages), received, inserted)
    return SyncResult(batch_id, len(pages), received, inserted, counts, cursor)


def load_accounts(client: BankClient, paths: Paths) -> int:
    accounts = client.accounts_get()
    now = _now()
    with duckdb.connect(str(paths.warehouse)) as con:
        ensure_schema(con)
        con.executemany(
            "insert or replace into raw.bank_accounts values (?,?,?,?,?,?,?,?)",
            [
                (
                    a["account_id"],
                    a["name"],
                    a["official_name"],
                    a["type"],
                    a["subtype"],
                    a["mask"],
                    a["institution"],
                    now,
                )
                for a in accounts
            ],
        )
    return len(accounts)


def load_user_labels(paths: Paths) -> int:
    """User labels are a small, mutable export -> full refresh is the honest strategy."""
    if not paths.user_labels.exists():
        return 0
    with paths.user_labels.open(encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    now = _now()
    with duckdb.connect(str(paths.warehouse)) as con:
        ensure_schema(con)
        con.execute("begin transaction")
        con.execute("delete from raw.user_category_labels")
        if rows:
            con.executemany(
                "insert into raw.user_category_labels values (?,?,?,?,?)",
                [
                    (r["transaction_id"], r["category"], r["labeled_at"], r["labeled_by"], now)
                    for r in rows
                ],
            )
        con.execute("commit")
    return len(rows)


def replay_landing(paths: Paths) -> int:
    """Rebuild ``raw.bank_transaction_events`` purely from landed files (disaster recovery).

    Already-present events are skipped by primary key, so replay is safe to run any time.
    """
    root = paths.landing_dir / "bank_api"
    with duckdb.connect(str(paths.warehouse)) as con:
        ensure_schema(con)
        seq = con.execute(
            "select coalesce(max(event_sequence), 0) from raw.bank_transaction_events"
        ).fetchall()[0][0]
        rows, now = [], _now()
        for batch in sorted(root.glob("batch=*")):
            batch_id = batch.name.split("=", 1)[1]
            for fp in sorted(batch.glob("page_*.json")):
                for event_type, txn in json.loads(fp.read_text(encoding="utf-8"))["ordered_events"]:
                    seq += 1
                    rows.append(_event_row(event_type, txn, seq, batch_id, now, now))
        return _insert_events(con, rows)
