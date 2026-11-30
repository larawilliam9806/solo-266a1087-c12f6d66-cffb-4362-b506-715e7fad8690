"""Service-level tests using a programmable fake origin (no HTTP)."""

from __future__ import annotations

import asyncio
import hashlib
from pathlib import Path

import pytest

from app.budget import EgressLedger
from app.errors import (
    OriginChecksumMismatch,
    OriginTruncated,
    QuotaExhausted,
)
from app.store import NearStore, RestoreService
from common.manifest import parse_manifest
from tests.conftest import make_bytes

BLOCK = 4096


def manifest_for(blocks: int = 2):
    specs = []
    for index in range(blocks):
        data = make_bytes(f"rp:{index}", BLOCK)
        specs.append(
            {
                "index": index,
                "length": len(data),
                "sha256": hashlib.sha256(data).hexdigest(),
                "file": f"{index:06d}.blk",
            }
        )
    return parse_manifest({"restore_points": [{"id": "rp", "blocks": specs}]})


class FakeOrigin:
    def __init__(self, manifest, *, delay: float = 0.0) -> None:
        self.manifest = manifest
        self.delay = delay
        self.calls: list[tuple[str, int]] = []
        self.fail_with: Exception | None = None
        self.bytes_before_failure = 0

    async def fetch_block(self, restore_point, spec, *, on_bytes_read, chunk_size=None):
        self.calls.append((restore_point, spec.index))
        if self.delay:
            await asyncio.sleep(self.delay)
        data = make_bytes(f"{restore_point}:{spec.index}", spec.length)
        if self.fail_with is not None:
            reported = min(self.bytes_before_failure, len(data))
            if reported:
                on_bytes_read(reported)
            raise self.fail_with
        on_bytes_read(len(data))
        if hashlib.sha256(data).hexdigest() != spec.sha256:
            raise OriginChecksumMismatch("bad digest")
        return data


def build_service(tmp_path: Path, *, budget: int = 1_000_000, delay: float = 0.0):
    manifest = manifest_for()
    origin = FakeOrigin(manifest, delay=delay)
    service = RestoreService(
        near_store=NearStore(tmp_path / "local"),
        ledger=EgressLedger(budget),
        origin=origin,  # type: ignore[arg-type]
    )
    return manifest, origin, service


class FakeBillOrigin:
    """Origin double that speaks the bill-mode callbacks and bill endpoint."""

    def __init__(self, manifest, *, bill_available: bool = True, delay: float = 0.0) -> None:
        self.manifest = manifest
        self.bill_available = bill_available
        self.delay = delay
        self.calls: list[tuple[str, int]] = []
        self.bill_calls: list[str] = []
        self._next_bill = 1

    async def fetch_block(self, restore_point, spec, *, on_bytes_read, on_bill_id=None, chunk_size=None):
        self.calls.append((restore_point, spec.index))
        if self.delay:
            await asyncio.sleep(self.delay)
        data = make_bytes(f"{restore_point}:{spec.index}", spec.length)
        if on_bill_id is not None:
            on_bill_id(f"bill-{self._next_bill:08d}")
            self._next_bill += 1
        on_bytes_read(len(data))
        return data

    async def fetch_bill(self, bill_id):
        self.bill_calls.append(bill_id)
        if not self.bill_available:
            return None
        from app.store import OriginBillView

        return OriginBillView(
            id=bill_id, bytes_to_http=4096, status="final", completed=True
        )


def build_bill_service(
    tmp_path: Path,
    *,
    budget: int = 1_000_000,
    bill_available: bool = True,
    delay: float = 0.0,
):
    manifest = manifest_for()
    origin = FakeBillOrigin(
        manifest, bill_available=bill_available, delay=delay
    )
    service = RestoreService(
        near_store=NearStore(tmp_path / "local"),
        ledger=EgressLedger(budget),
        origin=origin,  # type: ignore[arg-type]
        settlement_mode="bill",
    )
    return manifest, origin, service


async def test_cancelled_waiter_does_not_cancel_shared_fetch(tmp_path):
    manifest, origin, service = build_service(tmp_path, delay=0.2)
    spec = manifest.require_block("rp", 0)

    initiator = asyncio.create_task(service.get_block("rp", spec))
    await asyncio.sleep(0.05)  # let the fetch start
    assert service.in_flight_fetches == 1
    waiter = asyncio.create_task(service.get_block("rp", spec))
    await asyncio.sleep(0.02)

    initiator.cancel()
    with pytest.raises(asyncio.CancelledError):
        await initiator

    payload = await waiter
    assert payload.body == make_bytes("rp:0", BLOCK)
    assert payload.source == "origin"
    assert origin.calls == [("rp", 0)]
    assert service.in_flight_fetches == 0
    assert service.ledger.snapshot().used_bytes == BLOCK


async def test_waiter_can_join_after_initiator_gone(tmp_path):
    manifest, origin, service = build_service(tmp_path, delay=0.15)
    spec = manifest.require_block("rp", 1)

    initiator = asyncio.create_task(service.get_block("rp", spec))
    await asyncio.sleep(0.05)
    initiator.cancel()
    with pytest.raises(asyncio.CancelledError):
        await initiator
    # The fetch is still running; a new caller joins it.
    assert service.in_flight_fetches == 1
    payload = await service.get_block("rp", spec)
    assert payload.body == make_bytes("rp:1", BLOCK)
    assert origin.calls == [("rp", 1)]


async def test_quota_refusal_happens_before_origin_contact(tmp_path):
    manifest, origin, service = build_service(tmp_path, budget=BLOCK - 1)
    spec = manifest.require_block("rp", 0)
    with pytest.raises(QuotaExhausted):
        await service.get_block("rp", spec)
    assert origin.calls == []
    assert service.ledger.snapshot().reserved_bytes == 0
    assert service.ledger.snapshot().used_bytes == 0


async def test_checksum_failure_charges_read_bytes_and_returns_rest(tmp_path):
    manifest, origin, service = build_service(tmp_path, budget=BLOCK * 2)
    origin.fail_with = OriginChecksumMismatch("bad digest")
    origin.bytes_before_failure = BLOCK
    spec = manifest.require_block("rp", 0)
    with pytest.raises(OriginChecksumMismatch):
        await service.get_block("rp", spec)
    snapshot = service.ledger.snapshot()
    assert snapshot.used_bytes == BLOCK
    assert snapshot.reserved_bytes == 0


async def test_truncation_charges_only_delivered_bytes(tmp_path):
    manifest, origin, service = build_service(tmp_path, budget=BLOCK)
    origin.fail_with = OriginTruncated("short")
    origin.bytes_before_failure = 1000
    spec = manifest.require_block("rp", 1)
    with pytest.raises(OriginTruncated):
        await service.get_block("rp", spec)
    snapshot = service.ledger.snapshot()
    assert snapshot.used_bytes == 1000
    assert snapshot.remaining_bytes == BLOCK - 1000


async def test_near_store_wins_and_costs_nothing(tmp_path):
    manifest, origin, service = build_service(tmp_path)
    spec = manifest.require_block("rp", 0)
    target = tmp_path / "local" / "rp" / spec.filename
    target.parent.mkdir(parents=True)
    target.write_bytes(make_bytes("rp:0", BLOCK))
    payload = await service.get_block("rp", spec)
    assert payload.source == "near"
    assert origin.calls == []
    assert service.ledger.snapshot().used_bytes == 0


async def test_corrupt_near_block_falls_through_to_origin(tmp_path):
    manifest, origin, service = build_service(tmp_path)
    spec = manifest.require_block("rp", 0)
    target = tmp_path / "local" / "rp" / spec.filename
    target.parent.mkdir(parents=True)
    target.write_bytes(b"\x00" * BLOCK)
    payload = await service.get_block("rp", spec)
    assert payload.source == "origin"
    assert origin.calls == [("rp", 0)]


async def test_wrong_length_near_block_falls_through_to_origin(tmp_path):
    manifest, origin, service = build_service(tmp_path)
    spec = manifest.require_block("rp", 0)
    target = tmp_path / "local" / "rp" / spec.filename
    target.parent.mkdir(parents=True)
    target.write_bytes(b"\x00" * (BLOCK - 1))
    payload = await service.get_block("rp", spec)
    assert payload.source == "origin"


async def test_single_flight_keyed_by_restore_point_and_index(tmp_path):
    manifest, origin, service = build_service(tmp_path, delay=0.05)
    spec0 = manifest.require_block("rp", 0)
    spec1 = manifest.require_block("rp", 1)
    await asyncio.gather(
        service.get_block("rp", spec0),
        service.get_block("rp", spec1),
        service.get_block("rp", spec0),
    )
    assert sorted(origin.calls) == [("rp", 0), ("rp", 1)]
    assert service.ledger.snapshot().used_bytes == BLOCK * 2


async def test_bill_mode_success_settles_from_final_bill(tmp_path):
    manifest, origin, service = build_bill_service(tmp_path)
    spec = manifest.require_block("rp", 0)
    payload = await service.get_block("rp", spec)
    assert payload.source == "origin"
    assert payload.origin_bill_id
    assert payload.account_id is not None
    account = service.registry.get(payload.account_id)
    assert account.status == "settled"
    assert account.charged_bytes == BLOCK
    assert service.ledger.snapshot().reserved_bytes == 0
    assert service.ledger.snapshot().used_bytes == BLOCK


async def test_bill_mode_without_bill_holds_full_reservation(tmp_path):
    manifest, origin, service = build_bill_service(tmp_path, bill_available=False)
    spec = manifest.require_block("rp", 0)
    payload = await service.get_block("rp", spec)
    # The verified block is still delivered while the reservation is parked.
    assert payload.body == make_bytes("rp:0", BLOCK)
    account = service.registry.get(payload.account_id)
    assert account.status == "open"
    assert service.ledger.snapshot().reserved_bytes == BLOCK
    assert service.ledger.snapshot().used_bytes == 0

    # Re-check while the bill endpoint is still down changes nothing.
    result = await service.recheck_account(account.id)
    assert result.settled_now is False
    assert result.bill_available is False
    assert service.ledger.snapshot().reserved_bytes == BLOCK

    # Once the origin answers, the same account settles and frees the hold.
    origin.bill_available = True
    result = await service.recheck_account(account.id)
    assert result.settled_now is True
    assert result.final_bytes == BLOCK
    assert service.ledger.snapshot().reserved_bytes == 0
    assert service.ledger.snapshot().used_bytes == BLOCK


async def test_bill_mode_cancelled_fetch_parks_instead_of_leaking(tmp_path):
    """When the fetch task itself is cancelled, the reservation is parked.

    A request-level cancel normally only abandons the shielded waiter while the
    shared fetch keeps running, so this drives the internal fetch coroutine
    directly to exercise its cancellation cleanup.
    """
    manifest, origin, service = build_bill_service(
        tmp_path, budget=BLOCK * 2, delay=0.2
    )
    spec = manifest.require_block("rp", 0)
    fetch = asyncio.create_task(service._origin_fetch("rp", spec))
    await asyncio.sleep(0.05)
    fetch.cancel()
    with pytest.raises(asyncio.CancelledError):
        await fetch

    open_accounts = service.registry.list_accounts("open")
    assert len(open_accounts) == 1
    assert open_accounts[0].reserved_bytes == BLOCK
    assert "cancelled" in open_accounts[0].note
    # The full reservation is still held: nothing leaked, nothing was charged.
    assert service.ledger.snapshot().reserved_bytes == BLOCK
    assert service.ledger.snapshot().used_bytes == 0

    # The cancel landed before the origin handed over a bill id, so a recheck
    # cannot settle it: the hold stays intact rather than being guessed away.
    result = await service.recheck_account(open_accounts[0].id)
    assert result.settled_now is False
    assert result.bill_available is False
    assert service.ledger.snapshot().reserved_bytes == BLOCK
    assert service.registry.get(open_accounts[0].id).status == "open"


async def test_bill_mode_refetch_is_a_separate_account_and_bill(tmp_path):
    manifest, origin, service = build_bill_service(tmp_path, budget=BLOCK * 3)
    spec = manifest.require_block("rp", 0)
    first = await service.get_block("rp", spec)
    second = await service.get_block("rp", spec)
    assert first.origin_bill_id != second.origin_bill_id
    assert first.account_id != second.account_id
    assert len(service.registry.list_accounts()) == 2
    assert service.ledger.snapshot().used_bytes == BLOCK * 2
