"""Bill-mode behaviour when the origin bill cannot be obtained.

The restore side must then keep the *whole* block reservation on hold as an
open account rather than falling back to its local byte count.  A thin ASGI
wrapper simulates an origin whose bill endpoint answers 404 (or that hides its
bill id); block transfers still work normally.
"""

from __future__ import annotations

import contextlib

from offsite.main import create_app as create_origin_app
from tests.conftest import (
    RunningServer,
    build_sample,
    free_port,
    make_api_server,
)


class BillEndpointSuppressed:
    """ASGI wrapper: block routes pass through, /bills/* answers 404."""

    def __init__(self, app) -> None:
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http" and scope["path"].startswith("/bills/"):
            await send(
                {
                    "type": "http.response.start",
                    "status": 404,
                    "headers": [
                        (b"content-type", b"application/json"),
                    ],
                }
            )
            await send(
                {
                    "type": "http.response.body",
                    "body": b'{"error": {"code": "bill_not_found"}}',
                }
            )
            return
        await self.app(scope, receive, send)


@contextlib.asynccontextmanager
async def stack_without_bills(tmp_path, *, budget=4096):
    sample = build_sample(
        tmp_path / "data",
        {"rp": {"blocks": 2, "size": 1024, "missing_local": {0, 1}}},
    )
    inner = create_origin_app(
        root=sample.origin_root, manifest=sample.manifest
    )
    origin = RunningServer(BillEndpointSuppressed(inner), free_port())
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
        yield sample, api
    finally:
        await api.server.stop()
        await origin.stop()


async def test_missing_bill_holds_full_reservation_but_block_is_delivered(tmp_path):
    async with stack_without_bills(tmp_path) as (sample, api):
        async with api.client() as client:
            response = await client.get("/restore-points/rp/blocks/0")
        # The block itself verified fine: delivery does not wait for the bill.
        assert response.status_code == 200
        assert response.content == sample.blocks[("rp", 0)]

        snapshot = api.ledger.snapshot()
        assert snapshot.reserved_bytes == 1024
        assert snapshot.used_bytes == 0
        assert snapshot.remaining_bytes == 4096 - 1024

        open_accounts = api.registry.list_accounts("open")
        assert len(open_accounts) == 1
        account = open_accounts[0]
        assert account.origin_bill_id  # the block response still carried it
        assert account.note == "origin bill unavailable; full reservation held"
        assert account.observed_bytes == 1024


async def test_recheck_against_missing_bill_keeps_reservation_intact(tmp_path):
    async with stack_without_bills(tmp_path) as (sample, api):
        async with api.client() as client:
            await client.get("/restore-points/rp/blocks/0")
        account = api.registry.list_accounts("open")[0]

        for attempt in range(2):
            async with api.client() as client:
                response = await client.post(f"/accounts/{account.id}/recheck")
            assert response.status_code == 200
            body = response.json()
            assert body["settled_now"] is False
            assert body["bill_available"] is False
            assert body["account"]["status"] == "open"

        # Nothing was charged and the full reservation is still held.
        assert api.ledger.snapshot().reserved_bytes == 1024
        assert api.ledger.snapshot().used_bytes == 0
        refreshed = api.registry.get(account.id)
        assert refreshed.recheck_attempts == 2


async def test_held_reservation_still_counts_against_the_whole_block_gate(tmp_path):
    async with stack_without_bills(tmp_path, budget=2048) as (sample, api):
        async with api.client() as client:
            first = await client.get("/restore-points/rp/blocks/0")
            assert first.status_code == 200
            # One full block is parked; exactly one block of headroom remains.
            second = await client.get("/restore-points/rp/blocks/1")
            assert second.status_code == 200
            third = await client.get("/restore-points/rp/blocks/0")
        assert third.status_code == 507
        assert third.json()["error"]["code"] == "origin_budget_exhausted"
        assert len(api.registry.list_accounts("open")) == 2
