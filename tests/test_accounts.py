"""Unit tests for the bill-mode settlement account registry."""

from __future__ import annotations

import pytest

from app.accounts import SettlementRegistry


def test_open_account_holds_the_full_reservation_metadata():
    registry = SettlementRegistry()
    account = registry.open_account(
        ticket=7,
        restore_point="rp",
        block_index=3,
        reserved_bytes=1024,
        origin_bill_id="bill-00000001",
        observed_bytes=400,
        note="held",
    )
    assert account.id == 1
    assert account.status == "open"
    assert account.charged_bytes == 0
    assert account.refunded_bytes == 0
    assert registry.get(1) is account
    assert registry.counts() == {"total": 1, "open": 1, "settled": 0}


def test_accounts_are_listed_in_id_order_and_filterable():
    registry = SettlementRegistry()
    first = registry.open_account(
        ticket=1,
        restore_point="rp",
        block_index=0,
        reserved_bytes=10,
        origin_bill_id="bill-1",
        observed_bytes=0,
    )
    second = registry.open_account(
        ticket=2,
        restore_point="rp",
        block_index=1,
        reserved_bytes=10,
        origin_bill_id="bill-2",
        observed_bytes=0,
    )
    registry.mark_settled(first.id, charged_bytes=4)

    assert [account.id for account in registry.list_accounts()] == [1, 2]
    assert [account.id for account in registry.list_accounts("open")] == [2]
    assert [account.id for account in registry.list_accounts("settled")] == [1]
    assert registry.counts() == {"total": 2, "open": 1, "settled": 1}


def test_mark_settled_charges_and_refunds_the_difference():
    registry = SettlementRegistry()
    account = registry.open_account(
        ticket=1,
        restore_point="rp",
        block_index=0,
        reserved_bytes=1024,
        origin_bill_id="bill-1",
        observed_bytes=1024,
    )
    settled = registry.mark_settled(account.id, charged_bytes=700)
    assert settled.status == "settled"
    assert settled.charged_bytes == 700
    assert settled.refunded_bytes == 324
    assert settled.settled_at is not None


def test_settled_account_is_never_reopened():
    """Repeated re-checks must not settle one transfer twice."""
    registry = SettlementRegistry()
    account = registry.open_account(
        ticket=1,
        restore_point="rp",
        block_index=0,
        reserved_bytes=1024,
        origin_bill_id="bill-1",
        observed_bytes=1024,
    )
    registry.mark_settled(account.id, charged_bytes=700)
    again = registry.mark_settled(account.id, charged_bytes=999)
    assert again.status == "settled"
    assert again.charged_bytes == 700
    assert again.refunded_bytes == 324


def test_mark_settled_rejects_charges_above_the_reservation():
    registry = SettlementRegistry()
    account = registry.open_account(
        ticket=1,
        restore_point="rp",
        block_index=0,
        reserved_bytes=100,
        origin_bill_id="bill-1",
        observed_bytes=100,
    )
    with pytest.raises(ValueError):
        registry.mark_settled(account.id, charged_bytes=101)
    assert registry.get(account.id).status == "open"


def test_recheck_attempts_are_counted_without_closing_the_account():
    registry = SettlementRegistry()
    account = registry.open_account(
        ticket=1,
        restore_point="rp",
        block_index=0,
        reserved_bytes=100,
        origin_bill_id="bill-1",
        observed_bytes=50,
    )
    updated = registry.mark_recheck_attempt(account.id, note="still open")
    assert updated.recheck_attempts == 1
    assert updated.status == "open"
    assert updated.last_recheck is not None
    again = registry.mark_recheck_attempt(account.id)
    assert again.recheck_attempts == 2
    assert again.note == "still open"
