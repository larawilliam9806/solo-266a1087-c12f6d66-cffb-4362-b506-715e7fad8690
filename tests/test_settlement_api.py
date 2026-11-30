"""Bill settlement mode observed through the restore API.

Covers the full operator workflow:

* a successful origin fetch settles at once against the origin's final bill;
* a truncated transfer keeps the whole reservation open as a pending account
  until an operator re-check finds the final bill;
* re-check is idempotent (one transfer settles at most once);
* re-fetching a block books a separate account and needs fresh balance;
* accounts are in-memory and disappear when the service restarts.
"""

from __future__ import annotations

import contextlib

import httpx

from offsite.main import create_app as create_origin_app
from tests.conftest import (
    RunningServer,
    build_sample,
    free_port,
    make_api_server,
)


@contextlib.asynccontextmanager
async def bill_stack(tmp_path, *, budget=8192, size=1024, blocks=2, **origin_kwargs):
    sample = build_sample(
        tmp_path / "data",
        {
            "rp": {
                "blocks": blocks,
                "size": size,
                "missing_local": set(range(blocks)),
            }
        },
    )
    origin_app = create_origin_app(
        root=sample.origin_root,
        manifest=sample.manifest,
        allow_faults=True,
        **origin_kwargs,
    )
    origin = RunningServer(origin_app, free_port())
    await origin.start()
    api = make_api_server(
        sample,
        origin.base_url,
        free_port(),
        budget=budget,
        settlement_mode="bill",
    )
    await api.server.start()
    try:
        yield sample, api, origin
    finally:
        await api.server.stop()
        await origin.stop()


async def test_successful_fetch_settles_immediately_against_final_bill(tmp_path):
    async with bill_stack(tmp_path) as (sample, api, _origin):
        async with api.client() as client:
            response = await client.get("/restore-points/rp/blocks/0")
        assert response.status_code == 200
        assert response.content == sample.blocks[("rp", 0)]
        assert response.headers["x-block-source"] == "origin"
        bill_id = response.headers["x-origin-bill-id"]
        assert bill_id
        # The bill was final by the time the fetch finished, so the full block
        # was charged and nothing is held in reserve.
        snapshot = api.ledger.snapshot()
        assert snapshot.used_bytes == 1024
        assert snapshot.reserved_bytes == 0

        accounts = (await _get_accounts(api))["accounts"]
        assert len(accounts) == 1
        account = accounts[0]
        assert account["status"] == "settled"
        assert account["origin_bill_id"] == bill_id
        assert account["charged_bytes"] == 1024
        assert account["refunded_bytes"] == 0
        assert response.headers["x-settlement-account-id"] == str(account["id"])


async def test_truncated_transfer_parks_the_whole_reservation(tmp_path):
    """Cannot get the final bill in time -> full block reservation is held."""
    async with bill_stack(
        tmp_path, default_fault="truncate:400"
    ) as (sample, api, origin):
        async with api.client() as client:
            response = await client.get("/restore-points/rp/blocks/0")
        assert response.status_code == 502
        assert response.json()["error"]["code"] == "origin_truncated"

        snapshot = api.ledger.snapshot()
        # The whole 1024-byte reservation stays on hold; nothing is charged yet.
        assert snapshot.reserved_bytes == 1024
        assert snapshot.used_bytes == 0
        assert snapshot.remaining_bytes == 8192 - 1024

        listing = await _get_accounts(api, status="open")
        assert listing["counts"]["open"] == 1
        account = listing["accounts"][0]
        assert account["reserved_bytes"] == 1024
        assert account["observed_bytes"] == 400
        assert account["origin_bill_id"]
        assert "truncate" not in account["note"].lower() or account["note"]

        # The origin did finalise its own bill when the stream broke.
        origin_bill = origin.app.state.bills.get(account["origin_bill_id"])
        assert origin_bill.status == "final"
        assert origin_bill.bytes_to_http == 400


async def test_operator_recheck_settles_pending_account_and_refunds_rest(tmp_path):
    async with bill_stack(
        tmp_path, budget=4096, default_fault="truncate:400"
    ) as (sample, api, origin):
        async with api.client() as client:
            failed = await client.get("/restore-points/rp/blocks/0")
        assert failed.status_code == 502
        account = (await _get_accounts(api, status="open"))["accounts"][0]

        # Re-check: the origin now reports its final 400-byte usage.
        recheck = await _recheck(api, account["id"])
        assert recheck["settled_now"] is True
        assert recheck["final_bytes"] == 400
        settled = recheck["account"]
        assert settled["status"] == "settled"
        assert settled["charged_bytes"] == 400
        assert settled["refunded_bytes"] == 624

        snapshot = api.ledger.snapshot()
        assert snapshot.used_bytes == 400
        assert snapshot.reserved_bytes == 0
        assert snapshot.remaining_bytes == 4096 - 400

        # With the headroom returned, a whole-block fetch is affordable again.
        # The fault truncates every transfer, so re-fetch the same block: it
        # fails again, but as a *new* fetch with its own reservation and bill.
        async with api.client() as client:
            retry = await client.get("/restore-points/rp/blocks/0")
        assert retry.status_code == 502
        open_accounts = (await _get_accounts(api, status="open"))["accounts"]
        assert len(open_accounts) == 1
        assert open_accounts[0]["reserved_bytes"] == 1024


async def test_recheck_is_idempotent_and_settles_only_once(tmp_path):
    async with bill_stack(
        tmp_path, budget=4096, default_fault="truncate:400"
    ) as (sample, api, origin):
        async with api.client() as client:
            await client.get("/restore-points/rp/blocks/0")
        account = (await _get_accounts(api, status="open"))["accounts"][0]

        first = await _recheck(api, account["id"])
        second = await _recheck(api, account["id"])
        third = await _recheck(api, account["id"])
        assert first["settled_now"] is True
        assert second["settled_now"] is False
        assert third["settled_now"] is False
        assert second["note"] == "account already settled"
        # No double charge, no extra refund.
        assert api.ledger.snapshot().used_bytes == 400
        assert api.ledger.snapshot().reserved_bytes == 0


async def test_refetching_same_block_books_a_separate_account(tmp_path):
    """Each actual origin fetch is its own bill and its own account."""
    async with bill_stack(tmp_path, budget=4096, blocks=1) as (sample, api, _origin):
        async with api.client() as client:
            first = await client.get("/restore-points/rp/blocks/0")
            second = await client.get("/restore-points/rp/blocks/0")
        assert first.status_code == second.status_code == 200
        assert (
            first.headers["x-origin-bill-id"] != second.headers["x-origin-bill-id"]
        )
        accounts = (await _get_accounts(api))["accounts"]
        assert len(accounts) == 2
        assert {account["status"] for account in accounts} == {"settled"}
        # Two full fetches charged twice; no caching between requests.
        assert api.ledger.snapshot().used_bytes == 2048


async def test_pending_reservation_blocks_later_fetches_until_settled(tmp_path):
    """While a full block is parked on hold, the balance may not cover another."""
    # 1536 bytes: after one 1024-byte block is parked, only 512 remain, which
    # cannot cover another whole block.
    async with bill_stack(
        tmp_path, budget=1536, blocks=2, default_fault="truncate:100"
    ) as (sample, api, origin):
        async with api.client() as client:
            failed = await client.get("/restore-points/rp/blocks/0")
        assert failed.status_code == 502
        # 1024 of 1536 bytes are now held by the open account.
        async with api.client() as client:
            refused = await client.get("/restore-points/rp/blocks/1")
        assert refused.status_code == 507
        assert refused.json()["error"]["code"] == "origin_budget_exhausted"

        account = (await _get_accounts(api, status="open"))["accounts"][0]
        await _recheck(api, account["id"])
        # After settlement the unused 924 bytes come back, but 100 are charged,
        # leaving 1436: enough again to reserve one 1024-byte block.  The fault
        # truncates every transfer, so this re-fetch fails as a *new* fetch;
        # what matters is that it got past the budget gate and reserved bytes.
        async with api.client() as client:
            retry = await client.get("/restore-points/rp/blocks/0")
        assert retry.status_code == 502
        open_accounts = (await _get_accounts(api, status="open"))["accounts"]
        assert len(open_accounts) == 1
        assert open_accounts[0]["reserved_bytes"] == 1024


async def test_unknown_account_and_bad_filter_are_4xx(tmp_path):
    async with bill_stack(tmp_path) as (sample, api, _origin):
        async with api.client() as client:
            missing = await client.post("/accounts/999/recheck")
            bad_filter = await client.get("/accounts?status=weird")
        assert missing.status_code == 404
        assert missing.json()["error"]["code"] == "settlement_account_not_found"
        assert bad_filter.status_code == 400
        assert bad_filter.json()["error"]["code"] == "invalid_account_status"


async def test_accounts_are_in_memory_only(tmp_path):
    """Accounts describe one service run; restarting wipes them."""
    sample = build_sample(
        tmp_path / "data",
        {"rp": {"blocks": 1, "size": 1024, "missing_local": {0}}},
    )
    origin_app = create_origin_app(
        root=sample.origin_root, manifest=sample.manifest
    )
    origin = RunningServer(origin_app, free_port())
    await origin.start()
    try:
        api = make_api_server(
            sample,
            origin.base_url,
            free_port(),
            budget=4096,
            settlement_mode="bill",
        )
        await api.server.start()
        try:
            async with api.client() as client:
                await client.get("/restore-points/rp/blocks/0")
            assert len((await _get_accounts(api))["accounts"]) == 1
        finally:
            await api.server.stop()

        api2 = make_api_server(
            sample,
            origin.base_url,
            free_port(),
            budget=4096,
            settlement_mode="bill",
        )
        await api2.server.start()
        try:
            listing = await _get_accounts(api2)
            assert listing["accounts"] == []
            assert listing["counts"] == {"total": 0, "open": 0, "settled": 0}
        finally:
            await api2.server.stop()
    finally:
        await origin.stop()


async def test_direct_mode_keeps_legacy_settlement_and_no_accounts(tmp_path):
    sample = build_sample(
        tmp_path / "data",
        {"rp": {"blocks": 1, "size": 1024, "missing_local": {0}}},
    )
    origin_app = create_origin_app(
        root=sample.origin_root, manifest=sample.manifest
    )
    origin = RunningServer(origin_app, free_port())
    await origin.start()
    try:
        api = make_api_server(
            sample, origin.base_url, free_port(), budget=4096
        )  # default direct mode
        await api.server.start()
        try:
            async with api.client() as client:
                response = await client.get("/restore-points/rp/blocks/0")
            assert response.status_code == 200
            assert "x-settlement-account-id" not in response.headers
            assert api.ledger.snapshot().used_bytes == 1024
            assert api.ledger.snapshot().reserved_bytes == 0
            assert (await _get_accounts(api))["accounts"] == []
        finally:
            await api.server.stop()
    finally:
        await origin.stop()


async def _get_accounts(api, *, status: str | None = None) -> dict:
    async with api.client() as client:
        url = "/accounts" if status is None else f"/accounts?status={status}"
        response = await client.get(url)
    assert response.status_code == 200
    return response.json()


async def _recheck(api, account_id: int) -> dict:
    async with api.client() as client:
        response = await client.post(f"/accounts/{account_id}/recheck")
    assert response.status_code == 200
    return response.json()
