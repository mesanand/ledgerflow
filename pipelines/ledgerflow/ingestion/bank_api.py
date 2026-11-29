"""Bank aggregator client interface + a local mock that mimics Plaid ``/transactions/sync``.

The ingestion layer only depends on the :class:`BankClient` protocol, so swapping the mock
for a real Plaid sandbox client (``plaid-python``) is a constructor change, not a rewrite.

Semantics copied from Plaid's sync endpoint:
* opaque ``cursor``; ``None`` means "from the beginning";
* each page returns ``added`` / ``modified`` / ``removed`` arrays plus ``next_cursor`` and
  ``has_more``;
* a pending transaction that posts is delivered as a ``removed`` (pending id) plus an
  ``added`` (posted id with ``pending_transaction_id``).
"""

from __future__ import annotations

import base64
import json
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Protocol


@dataclass(frozen=True)
class SyncPage:
    added: list[dict]
    modified: list[dict]
    removed: list[dict]
    next_cursor: str
    has_more: bool
    # Position of each event in the provider's stream, kept so the loader can preserve order
    # across added/modified/removed arrays (Plaid itself guarantees ordering per page).
    ordered_events: list[tuple[str, dict]]


class BankClient(Protocol):
    def accounts_get(self) -> list[dict]: ...

    def transactions_sync(self, cursor: str | None, count: int = 500) -> SyncPage: ...


def _encode_cursor(seq: int) -> str:
    return base64.urlsafe_b64encode(f"v1:{seq}".encode()).decode()


def _decode_cursor(cursor: str | None) -> int:
    if not cursor:
        return 0
    raw = base64.urlsafe_b64decode(cursor.encode()).decode()
    version, _, seq = raw.partition(":")
    if version != "v1":
        raise ValueError(f"Unsupported cursor version: {version!r}")
    return int(seq)


class MockBankAPI:
    """Serves a generated event log as if it were the aggregator's server.

    ``as_of`` simulates wall-clock time on the provider side: events whose ``available_at``
    is later than ``as_of`` have not "happened" yet. Running ingestion with an increasing
    ``as_of`` reproduces realistic daily incremental syncs.
    """

    def __init__(
        self,
        event_log_path: Path,
        accounts_path: Path,
        as_of: datetime | None = None,
        fail_after_pages: int | None = None,
    ):
        self._events = [
            json.loads(line)
            for line in event_log_path.read_text(encoding="utf-8").splitlines()
            if line
        ]
        self._accounts = json.loads(accounts_path.read_text(encoding="utf-8"))
        self.as_of = as_of
        self._pages_served = 0
        self._fail_after_pages = fail_after_pages  # fault injection for tests

    def _visible(self) -> list[dict]:
        if self.as_of is None:
            return self._events
        cutoff = self.as_of.isoformat(timespec="seconds")
        return [e for e in self._events if e["available_at"] <= cutoff]

    def accounts_get(self) -> list[dict]:
        return list(self._accounts)

    def transactions_sync(self, cursor: str | None, count: int = 500) -> SyncPage:
        if self._fail_after_pages is not None and self._pages_served >= self._fail_after_pages:
            raise ConnectionError("simulated provider outage")
        start = _decode_cursor(cursor)
        visible = [e for e in self._visible() if e["seq"] > start]
        page = visible[:count]
        self._pages_served += 1
        next_seq = page[-1]["seq"] if page else start
        buckets: dict[str, list[dict]] = {"added": [], "modified": [], "removed": []}
        ordered = []
        for e in page:
            buckets[e["type"]].append(e["transaction"])
            ordered.append((e["type"], e["transaction"]))
        return SyncPage(
            added=buckets["added"],
            modified=buckets["modified"],
            removed=buckets["removed"],
            next_cursor=_encode_cursor(next_seq),
            has_more=len(visible) > count,
            ordered_events=ordered,
        )
