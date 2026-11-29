"""Deterministic synthetic personal-finance data generator.

Produces what a bank aggregator (Plaid's ``/transactions/sync``) would expose for one user:

* an **event log** of ``added`` / ``modified`` / ``removed`` transaction events, including
  the pending -> posted lifecycle (pending txn removed, posted txn added with
  ``pending_transaction_id``), late merchant enrichment, and tip adjustments;
* account metadata;
* a sparse set of **user-supplied category labels** (with a little label noise);
* a hidden **ground truth** file (true category + injected anomalies) used only to evaluate
  the pipeline offline -- it is never loaded into the warehouse.

Real-world messiness is intentional: processor prefixes (``SQ *``, ``TST*``), store numbers,
debit-card prefixes, refunds, duplicate charges, price changes on subscriptions, and a long
tail of local merchants that no rule set covers.
"""

from __future__ import annotations

import csv
import json
import math
from collections import defaultdict
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta
from pathlib import Path

import numpy as np

from ledgerflow.config import DEFAULT_END, DEFAULT_START, Paths
from ledgerflow.generator import catalog
from ledgerflow.generator.catalog import Merchant, SpendProfile

CHECKING = "acc_chk_1907"
CREDIT = "acc_cc_5521"
SAVINGS = "acc_sav_4821"

ACCOUNTS = [
    {
        "account_id": CHECKING,
        "name": "Northbank Everyday Checking",
        "official_name": "Everyday Checking",
        "type": "depository",
        "subtype": "checking",
        "mask": "1907",
        "institution": "Northbank",
    },
    {
        "account_id": CREDIT,
        "name": "Northbank Rewards Visa",
        "official_name": "Rewards Visa Signature",
        "type": "credit",
        "subtype": "credit card",
        "mask": "5521",
        "institution": "Northbank",
    },
    {
        "account_id": SAVINGS,
        "name": "Northbank High-Yield Savings",
        "official_name": "High-Yield Savings",
        "type": "depository",
        "subtype": "savings",
        "mask": "4821",
        "institution": "Northbank",
    },
]


@dataclass(frozen=True)
class GeneratorConfig:
    seed: int = 42
    start_date: date = DEFAULT_START
    end_date: date = DEFAULT_END
    # Users label what the app could not categorise far more often than what it could
    # (apps prompt for it). Chain merchants: 10%; long-tail local merchants: 35%.
    label_fraction: float = 0.10
    local_label_fraction: float = 0.35
    label_noise: float = 0.02
    pending_fraction: float = 0.35
    modified_fraction: float = 0.03
    enrichment_rate: float = 0.6  # share of chain txns where the bank supplies merchant_name
    activity_multiplier: float = 1.6  # scales variable-spend frequency (~100 txns/month)
    local_pool_size: int = 18  # distinct local merchants per category (people revisit shops)
    n_amount_spikes: int = 14
    n_duplicate_charges: int = 12
    n_new_merchant_large: int = 8

    @property
    def horizon(self) -> datetime:
        """The simulated 'now' at the end of the generation window."""
        return datetime.combine(self.end_date + timedelta(days=1), datetime.min.time()) + timedelta(
            hours=6
        )


@dataclass
class Txn:
    account_id: str
    posted_date: date
    amount: float  # Plaid convention: positive = money OUT of the account
    descriptor: str
    category: str
    merchant: str
    channel: str = "in store"
    is_card: bool = True
    authorized_date: date | None = None
    bank_merchant_name: str | None = None
    anomaly_type: str | None = None
    is_local: bool = False
    transaction_id: str = ""


@dataclass
class GeneratedData:
    events: list[dict]
    accounts: list[dict]
    ground_truth: list[dict]
    user_labels: list[dict]
    stats: dict = field(default_factory=dict)


class SyntheticBankGenerator:
    def __init__(self, config: GeneratorConfig | None = None):
        self.cfg = config or GeneratorConfig()
        self.rng = np.random.default_rng(self.cfg.seed)
        self._store_numbers: dict[str, int] = {}
        self._local_pools = {
            p.category: self._build_local_pool(p, self.cfg.local_pool_size)
            for p in catalog.PROFILES
        }

    # ------------------------------------------------------------------ helpers
    def _new_id(self) -> str:
        return self.rng.bytes(12).hex()

    def _amount(self, median: float, sigma: float) -> float:
        return round(float(self.rng.lognormal(math.log(median), sigma)), 2)

    def _store_no(self, merchant_name: str) -> int:
        if merchant_name not in self._store_numbers:
            self._store_numbers[merchant_name] = int(self.rng.integers(100, 9999))
        return self._store_numbers[merchant_name]

    def _build_local_pool(self, profile: SpendProfile, size: int = 30) -> list[str]:
        names: set[str] = set()
        while len(names) < size:
            first = self.rng.choice(catalog.LOCAL_FIRST_WORDS)
            suffix = self.rng.choice(profile.local_suffixes)
            names.add(f"{first} {suffix}")
        return sorted(names)

    def _month_starts(self) -> list[date]:
        d = self.cfg.start_date.replace(day=1)
        months = []
        while d <= self.cfg.end_date:
            months.append(d)
            d = (d.replace(day=28) + timedelta(days=4)).replace(day=1)
        return months

    def _clip(self, d: date) -> date | None:
        return d if self.cfg.start_date <= d <= self.cfg.end_date else None

    @staticmethod
    def _days_in_month(m: date) -> int:
        nxt = (m.replace(day=28) + timedelta(days=4)).replace(day=1)
        return (nxt - m).days

    def _card_descriptor(self, base: str, account_id: str, txn_date: date) -> str:
        if account_id == CHECKING:
            prefix = self.rng.choice(
                [
                    "POS DEBIT ",
                    f"CHECKCARD {txn_date:%m%d} ",
                    f"PURCHASE AUTHORIZED ON {txn_date:%m/%d} ",
                ]
            )
            return f"{prefix}{base}"
        return base

    # ------------------------------------------------------------- generators
    def _variable_spend(self, month: date) -> list[Txn]:
        txns: list[Txn] = []
        for profile in catalog.PROFILES:
            rate = (
                profile.monthly_rate
                * self.cfg.activity_multiplier
                * (profile.seasonality or {}).get(month.month, 1.0)
            )
            for _ in range(int(self.rng.poisson(rate))):
                day = month + timedelta(days=int(self.rng.integers(0, self._days_in_month(month))))
                if self._clip(day) is None:
                    continue
                txns.append(self._purchase(profile, day))
        return txns

    def _purchase(self, profile: SpendProfile, day: date, city: str | None = None) -> Txn:
        account = CREDIT if self.rng.random() < 0.8 else CHECKING
        is_local = bool(self.rng.random() < profile.local_share)
        if is_local:
            name = str(self.rng.choice(self._local_pools[profile.category]))
            city = city or str(self.rng.choice(catalog.CITIES))
            prefix = self.rng.choice(["", "", "SQ *", "TST* ", "SP * "])
            base = f"{prefix}{name} {city}"
            amount = self._amount(profile.local_median, profile.local_sigma)
            merchant, enriched, channel = name.title(), None, "in store"
        else:
            weights = np.array([m.weight for m in profile.chains])
            m: Merchant = profile.chains[
                int(self.rng.choice(len(profile.chains), p=weights / weights.sum()))
            ]
            store = (
                int(self.rng.integers(10**7, 10**8))
                if "*" in m.descriptor
                else self._store_no(m.name)
            )
            base = m.descriptor.format(n=store)
            if m.channel == "in store":
                base = f"{base} {city or self.rng.choice(catalog.CITIES)}"
            amount = self._amount(m.median, m.sigma)
            merchant, channel = m.name, m.channel
            enriched = m.name if self.rng.random() < self.cfg.enrichment_rate else None
        return Txn(
            account_id=account,
            posted_date=day,
            amount=amount,
            descriptor=self._card_descriptor(base, account, day),
            category=profile.category,
            merchant=merchant,
            channel=channel,
            bank_merchant_name=enriched,
            is_local=is_local,
        )

    def _recurring(self, month: date) -> list[Txn]:
        """Fixed bills, subscriptions, transfers, fees. Price changes are intentional."""
        out: list[Txn] = []
        winter = math.cos((month.month - 1) / 12 * 2 * math.pi)  # 1 in Jan, -1 in Jul

        def add(
            day: int,
            amount: float,
            desc: str,
            category: str,
            merchant: str,
            account: str = CHECKING,
            card: bool = False,
            channel: str = "other",
        ) -> None:
            d = self._clip(month.replace(day=min(day, self._days_in_month(month))))
            if d is not None:
                out.append(
                    Txn(
                        account,
                        d,
                        round(amount, 2),
                        desc,
                        category,
                        merchant,
                        channel,
                        is_card=card,
                        bank_merchant_name=merchant if not card else None,
                    )
                )

        rent = 2150.0 if month < date(2025, 9, 1) else 2225.0
        add(1, rent, f"BEACON PROP MGMT ACH WEB {month:%Y%m}", "Housing", "Beacon Property Mgmt")
        add(5, 12.50, "LEMONADE INSURANCE CO", "Housing", "Lemonade", CREDIT, True, "online")
        add(
            15,
            95 + 45 * max(winter, 0) + float(self.rng.normal(0, 8)),
            "EVERSOURCE ENERGY BILL PAY",
            "Utilities",
            "Eversource",
        )
        add(
            18,
            25 + 95 * max(winter, 0) + float(self.rng.normal(0, 6)),
            "NATIONAL GRID GAS PAYMENT",
            "Utilities",
            "National Grid",
        )
        add(
            9,
            79.99 if month < date(2025, 9, 1) else 84.99,
            "COMCAST XFINITY AUTOPAY",
            "Utilities",
            "Xfinity",
            CREDIT,
            True,
            "online",
        )
        add(20, 65.00, "VERIZON WIRELESS PAYMENTS", "Utilities", "Verizon", CREDIT, True, "online")
        add(1, 90.00, "MBTA CHARLIECARD MONTHLY", "Transportation", "MBTA", CREDIT, True, "online")
        # Subscriptions (card-on-file, online)
        add(
            8,
            15.49 if month < date(2025, 4, 1) else 17.99,
            "NETFLIX.COM",
            "Subscriptions",
            "Netflix",
            CREDIT,
            True,
            "online",
        )
        add(12, 11.99, "SPOTIFY USA", "Subscriptions", "Spotify", CREDIT, True, "online")
        add(
            3,
            2.99,
            "APPLE.COM/BILL ICLOUD",
            "Subscriptions",
            "Apple iCloud",
            CREDIT,
            True,
            "online",
        )
        add(
            18,
            4.25 if month < date(2025, 11, 1) else 17.00,
            "NYTIMES DIGITAL",
            "Subscriptions",
            "New York Times",
            CREDIT,
            True,
            "online",
        )
        if month >= date(2025, 3, 1):
            add(
                22,
                20.00,
                "OPENAI *CHATGPT SUBSCR",
                "Subscriptions",
                "OpenAI",
                CREDIT,
                True,
                "online",
            )
        add(
            17,
            24.99,
            "PLANET FITNESS CLUB FEES",
            "Health & Fitness",
            "Planet Fitness",
            CREDIT,
            True,
        )
        if month.month == 2:
            add(14, 95.00, "ANNUAL MEMBERSHIP FEE", "Fees & Interest", "Northbank", CREDIT)
        # Savings sweep + interest
        add(2, 500.00, "ONLINE TRANSFER TO SAV XXXXXX4821", "Transfer", "Northbank")
        add(2, -500.00, "ONLINE TRANSFER FROM CHK XXXXXX1907", "Transfer", "Northbank", SAVINGS)
        add(
            28,
            -round(8 + 1.6 * self._month_index(month), 2),
            "INTEREST PAYMENT",
            "Income",
            "Northbank",
            SAVINGS,
        )
        # ATM fees + Venmo (P2P is a transfer, not spend)
        for _ in range(int(self.rng.poisson(0.35))):
            add(
                int(self.rng.integers(1, 29)),
                3.50,
                "ATM FEE NON-NETWORK",
                "Fees & Interest",
                "Northbank",
            )
        for _ in range(int(self.rng.poisson(2.0))):
            add(
                int(self.rng.integers(1, 29)),
                self._amount(28, 0.5),
                f"VENMO PAYMENT {int(self.rng.integers(10**9, 10**10))}",
                "Transfer",
                "Venmo",
            )
        if self.rng.random() < 0.3:
            add(
                int(self.rng.integers(1, 29)),
                -self._amount(40, 0.5),
                "VENMO CASHOUT",
                "Transfer",
                "Venmo",
            )
        return out

    def _month_index(self, month: date) -> int:
        s = self.cfg.start_date
        return (month.year - s.year) * 12 + month.month - s.month

    def _payroll(self) -> list[Txn]:
        out = []
        d = self.cfg.start_date
        while d.weekday() != 4:  # first Friday
            d += timedelta(days=1)
        while d <= self.cfg.end_date:
            raises = sum(d >= r for r in (date(2025, 7, 1), date(2026, 7, 1)))
            net = 3200.0 * (1.04**raises) + float(self.rng.normal(0, 12))
            out.append(
                Txn(
                    CHECKING,
                    d,
                    -round(net, 2),
                    "ACME ANALYTICS DIR DEP PPD ID 9876543210",
                    "Income",
                    "Acme Analytics",
                    "other",
                    is_card=False,
                    bank_merchant_name="Acme Analytics",
                )
            )
            d += timedelta(days=14)
        return out

    def _travel(self, month: date) -> list[Txn]:
        if self.rng.random() > 0.22:
            return []
        out = []
        start = month + timedelta(days=int(self.rng.integers(0, 20)))
        if self._clip(start) is None:
            return []
        city = str(self.rng.choice(catalog.TRAVEL_CITIES))
        booked = start - timedelta(days=int(self.rng.integers(14, 45)))
        for pool, when in ((catalog.TRAVEL_FLIGHTS, booked), (catalog.TRAVEL_LODGING, start)):
            m = pool[int(self.rng.integers(0, len(pool)))]
            if self._clip(when) is None:
                continue
            desc = m.descriptor.format(n=int(self.rng.integers(10**6, 10**7)))
            out.append(
                Txn(
                    CREDIT,
                    when,
                    self._amount(m.median, m.sigma),
                    desc,
                    "Travel",
                    m.name,
                    m.channel,
                    bank_merchant_name=m.name if self.rng.random() < 0.7 else None,
                )
            )
        dining = next(p for p in catalog.PROFILES if p.category == "Dining")
        for i in range(int(self.rng.integers(2, 5))):
            day = self._clip(start + timedelta(days=i))
            if day is not None:
                out.append(self._purchase(dining, day, city=city))
        return out

    def _refunds(self, txns: list[Txn]) -> list[Txn]:
        out = []
        for t in txns:
            if t.category == "Shopping" and t.amount > 15 and self.rng.random() < 0.04:
                d = self._clip(t.posted_date + timedelta(days=int(self.rng.integers(5, 21))))
                if d is not None:
                    out.append(replace(t, posted_date=d, amount=-t.amount, anomaly_type=None))
        return out

    def _card_payments(self, txns: list[Txn]) -> list[Txn]:
        """Pay the full credit-card statement on the 25th of the following month."""
        by_month: dict[date, float] = defaultdict(float)
        for t in txns:
            if t.account_id == CREDIT:
                by_month[t.posted_date.replace(day=1)] += t.amount
        out = []
        for m, bal in sorted(by_month.items()):
            pay_day = self._clip((m.replace(day=28) + timedelta(days=4)).replace(day=25))
            if pay_day is None or bal <= 0:
                continue
            amt = round(bal, 2)
            out.append(
                Txn(
                    CHECKING,
                    pay_day,
                    amt,
                    "NORTHBANK CARD PMT ONLINE XXXXX5521",
                    "Transfer",
                    "Northbank",
                    "other",
                    is_card=False,
                    bank_merchant_name="Northbank",
                )
            )
            out.append(
                Txn(
                    CREDIT,
                    pay_day,
                    -amt,
                    "PAYMENT THANK YOU",
                    "Transfer",
                    "Northbank",
                    "other",
                    is_card=False,
                )
            )
        return out

    def _inject_anomalies(self, txns: list[Txn]) -> list[Txn]:
        warmup = self.cfg.start_date + timedelta(days=120)
        spikeable = [
            i
            for i, t in enumerate(txns)
            if t.category in {"Groceries", "Dining", "Coffee", "Transportation", "Entertainment"}
            and t.posted_date > warmup
            and t.amount > 0
        ]
        for i in self.rng.choice(spikeable, self.cfg.n_amount_spikes, replace=False):
            t = txns[int(i)]
            txns[int(i)] = replace(
                t,
                amount=round(t.amount * float(self.rng.uniform(6, 15)), 2),
                anomaly_type="amount_spike",
            )
        dup_candidates = [
            i
            for i, t in enumerate(txns)
            if t.is_card
            and t.amount >= 20
            and t.anomaly_type is None
            and t.posted_date > warmup
            and t.category not in {"Subscriptions", "Travel"}
        ]
        extra: list[Txn] = []
        for i in self.rng.choice(dup_candidates, self.cfg.n_duplicate_charges, replace=False):
            t = txns[int(i)]
            d = self._clip(t.posted_date + timedelta(days=int(self.rng.integers(0, 3))))
            if d is not None:
                extra.append(replace(t, posted_date=d, anomaly_type="duplicate_charge"))
        days = (self.cfg.end_date - warmup).days
        for name in catalog.SUSPICIOUS_MERCHANTS[: self.cfg.n_new_merchant_large]:
            d = warmup + timedelta(days=int(self.rng.integers(0, days)))
            extra.append(
                Txn(
                    CREDIT,
                    d,
                    round(float(self.rng.uniform(900, 2400)), 2),
                    f"{name} {self.rng.choice(['ONLINE', 'WWW', 'NY NY', 'DE'])}",
                    "Shopping",
                    name.title(),
                    "online",
                    anomaly_type="new_merchant_large",
                )
            )
        return txns + extra

    # ---------------------------------------------------------------- events
    def _to_payload(
        self,
        t: Txn,
        *,
        txn_id: str,
        pending: bool,
        pending_id: str | None,
        amount: float | None = None,
        merchant_name: str | None = None,
        descriptor: str | None = None,
    ) -> dict:
        return {
            "transaction_id": txn_id,
            "account_id": t.account_id,
            "amount": round(t.amount if amount is None else amount, 2),
            "iso_currency_code": "USD",
            "date": (t.authorized_date if pending else t.posted_date).isoformat(),
            "authorized_date": t.authorized_date.isoformat() if t.authorized_date else None,
            "name": descriptor or t.descriptor,
            "merchant_name": merchant_name if merchant_name is not None else t.bank_merchant_name,
            "pending": pending,
            "pending_transaction_id": pending_id,
            "payment_channel": t.channel,
        }

    def _build_events(self, txns: list[Txn]) -> tuple[list[dict], list[dict]]:
        horizon = self.cfg.horizon
        events: list[tuple[datetime, str, dict]] = []
        truth: list[dict] = []

        def at(d: date, lo: float, hi: float) -> datetime:
            return datetime.combine(d, datetime.min.time()) + timedelta(
                hours=float(self.rng.uniform(lo, hi))
            )

        for t in txns:
            t.transaction_id = self._new_id()
            post_avail = at(t.posted_date, 4, 30)
            visible_id: str | None = None
            if t.is_card and t.amount > 0 and self.rng.random() < self.cfg.pending_fraction:
                pend_id = self._new_id()
                tip = t.category == "Dining" and t.channel == "in store"
                pend_amount = (
                    round(t.amount / float(self.rng.uniform(1.15, 1.22)), 2) if tip else t.amount
                )
                pend_avail = at(t.authorized_date or t.posted_date, 0.1, 12)
                post_avail = max(
                    post_avail, pend_avail + timedelta(hours=1)
                )  # posts after it authorises
                if pend_avail <= horizon:
                    events.append(
                        (
                            pend_avail,
                            "added",
                            self._to_payload(
                                t, txn_id=pend_id, pending=True, pending_id=None, amount=pend_amount
                            ),
                        )
                    )
                    visible_id = pend_id
                if post_avail <= horizon:
                    events.append(
                        (
                            post_avail,
                            "removed",
                            {"transaction_id": pend_id, "account_id": t.account_id},
                        )
                    )
                    events.append(
                        (
                            post_avail + timedelta(seconds=1),
                            "added",
                            self._to_payload(
                                t, txn_id=t.transaction_id, pending=False, pending_id=pend_id
                            ),
                        )
                    )
                    visible_id = t.transaction_id
            elif post_avail <= horizon:
                events.append(
                    (
                        post_avail,
                        "added",
                        self._to_payload(
                            t, txn_id=t.transaction_id, pending=False, pending_id=None
                        ),
                    )
                )
                visible_id = t.transaction_id

            if visible_id == t.transaction_id and self.rng.random() < self.cfg.modified_fraction:
                mod_at = post_avail + timedelta(days=float(self.rng.uniform(1, 5)))
                if mod_at <= horizon:
                    events.append(
                        (
                            mod_at,
                            "modified",
                            self._to_payload(
                                t,
                                txn_id=t.transaction_id,
                                pending=False,
                                pending_id=None,
                                merchant_name=t.merchant,
                            ),
                        )
                    )
            if visible_id is not None:
                truth.append(
                    {
                        "transaction_id": visible_id,
                        "true_category": t.category,
                        "true_merchant": t.merchant,
                        "anomaly_type": t.anomaly_type or "",
                        "is_pending": visible_id != t.transaction_id,
                        "posted_date": t.posted_date.isoformat(),
                        "is_local_merchant": t.is_local,
                    }
                )

        events.sort(key=lambda e: e[0])
        log = [
            {
                "seq": i + 1,
                "available_at": ts.isoformat(timespec="seconds"),
                "type": kind,
                "transaction": payload,
            }
            for i, (ts, kind, payload) in enumerate(events)
        ]
        return log, truth

    def _user_labels(self, truth: list[dict]) -> list[dict]:
        labels = []
        cats = list(catalog.CATEGORIES)
        for row in truth:
            rate = (
                self.cfg.local_label_fraction
                if row["is_local_merchant"]
                else self.cfg.label_fraction
            )
            if row["is_pending"] or self.rng.random() > rate:
                continue
            cat = row["true_category"]
            if self.rng.random() < self.cfg.label_noise:
                cat = str(self.rng.choice([c for c in cats if c != cat]))
            labeled_at = date.fromisoformat(row["posted_date"]) + timedelta(
                days=int(self.rng.integers(0, 10))
            )
            labels.append(
                {
                    "transaction_id": row["transaction_id"],
                    "category": cat,
                    "labeled_at": min(labeled_at, self.cfg.end_date).isoformat(),
                    "labeled_by": "app_user",
                }
            )
        return labels

    # ------------------------------------------------------------------- main
    def generate(self) -> GeneratedData:
        txns: list[Txn] = self._payroll()
        for month in self._month_starts():
            txns += self._variable_spend(month)
            txns += self._recurring(month)
            txns += self._travel(month)
        txns += self._refunds(txns)
        txns = self._inject_anomalies(txns)
        for t in txns:
            lag = int(self.rng.integers(0, 4)) if t.is_card else 0
            t.authorized_date = t.posted_date - timedelta(days=lag)
        txns += self._card_payments(txns)
        for t in txns:
            t.authorized_date = t.authorized_date or t.posted_date
        txns.sort(key=lambda t: (t.posted_date, t.account_id, t.descriptor, t.amount))

        events, truth = self._build_events(txns)
        labels = self._user_labels(truth)
        stats = {
            "transactions": len(truth),
            "events": len(events),
            "events_by_type": {
                k: sum(e["type"] == k for e in events) for k in ("added", "modified", "removed")
            },
            "user_labels": len(labels),
            "injected_anomalies": sum(bool(r["anomaly_type"]) for r in truth),
            "window": [self.cfg.start_date.isoformat(), self.cfg.end_date.isoformat()],
        }
        return GeneratedData(events, ACCOUNTS, truth, labels, stats)


def write_generated(data: GeneratedData, paths: Paths) -> None:
    paths.ensure()
    with paths.bank_event_log.open("w", encoding="utf-8") as f:
        for e in data.events:
            f.write(json.dumps(e, separators=(",", ":")) + "\n")
    paths.bank_accounts.write_text(json.dumps(data.accounts, indent=2), encoding="utf-8")
    _write_csv(paths.ground_truth, data.ground_truth)
    _write_csv(
        paths.user_labels,
        data.user_labels,
        fieldnames=["transaction_id", "category", "labeled_at", "labeled_by"],
    )
    (paths.source_dir / "generator_stats.json").write_text(
        json.dumps(data.stats, indent=2), encoding="utf-8"
    )


def _write_csv(path: Path, rows: list[dict], fieldnames: list[str] | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = fieldnames or (list(rows[0].keys()) if rows else [])
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(rows)


def generate_to_disk(paths: Paths, config: GeneratorConfig | None = None) -> dict:
    data = SyntheticBankGenerator(config).generate()
    write_generated(data, paths)
    return data.stats


__all__ = ["GeneratedData", "GeneratorConfig", "SyntheticBankGenerator", "generate_to_disk"]
