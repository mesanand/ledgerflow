from __future__ import annotations

from collections import Counter

from ledgerflow.generator.catalog import CATEGORIES
from ledgerflow.generator.synthetic import SyntheticBankGenerator
from tests.conftest import SMALL


def test_generation_is_deterministic():
    a = SyntheticBankGenerator(SMALL).generate()
    b = SyntheticBankGenerator(SMALL).generate()
    assert a.events == b.events
    assert a.user_labels == b.user_labels


def test_event_stream_is_ordered_and_sequenced(small_data):
    seqs = [e["seq"] for e in small_data.events]
    assert seqs == list(range(1, len(seqs) + 1))
    times = [e["available_at"] for e in small_data.events]
    assert times == sorted(times)


def test_every_removed_event_refers_to_a_previously_added_pending_txn(small_data):
    added_pending = set()
    for e in small_data.events:
        txn = e["transaction"]
        if e["type"] == "added" and txn["pending"]:
            added_pending.add(txn["transaction_id"])
        if e["type"] == "removed":
            assert txn["transaction_id"] in added_pending


def test_posted_txns_reference_their_pending_parent(small_data):
    removed = {
        e["transaction"]["transaction_id"] for e in small_data.events if e["type"] == "removed"
    }
    posted_with_parent = [
        e["transaction"]
        for e in small_data.events
        if e["type"] == "added" and e["transaction"]["pending_transaction_id"]
    ]
    assert posted_with_parent, "expected some pending->posted transitions"
    assert all(t["pending_transaction_id"] in removed for t in posted_with_parent)


def test_anomalies_are_injected_and_labelled(small_data):
    kinds = Counter(r["anomaly_type"] for r in small_data.ground_truth if r["anomaly_type"])
    assert kinds["amount_spike"] == SMALL.n_amount_spikes
    assert kinds["new_merchant_large"] == SMALL.n_new_merchant_large
    assert 0 < kinds["duplicate_charge"] <= SMALL.n_duplicate_charges


def test_categories_and_labels_are_valid(small_data):
    assert {r["true_category"] for r in small_data.ground_truth} <= set(CATEGORIES)
    truth_ids = {r["transaction_id"] for r in small_data.ground_truth}
    assert all(lbl["transaction_id"] in truth_ids for lbl in small_data.user_labels)
    share = len(small_data.user_labels) / len(small_data.ground_truth)
    assert 0.08 < share < 0.22


def test_credit_card_payments_mirror_on_both_accounts(small_data):
    payments = [
        e["transaction"]
        for e in small_data.events
        if e["type"] == "added"
        and e["transaction"]["name"] in ("PAYMENT THANK YOU", "NORTHBANK CARD PMT ONLINE XXXXX5521")
    ]
    assert payments
    assert abs(sum(t["amount"] for t in payments)) < 0.01
