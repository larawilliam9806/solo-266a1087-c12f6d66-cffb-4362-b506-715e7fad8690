"""Origin-side usage bills: per-transfer accounting and the re-check endpoint."""

from __future__ import annotations

import asyncio
import contextlib

import httpx

from offsite.main import create_app as create_origin_app
from tests.conftest import (
    RunningServer,
    build_sample,
    free_port,
)


@contextlib.asynccontextmanager
async def origin_stack(tmp_path, **kwargs):
    sample = build_sample(
        tmp_path / "data",
        {"rp": {"blocks": 1, "size": 4096, "missing_local": {0}}},
    )
    app = create_origin_app(
        root=sample.origin_root, manifest=sample.manifest, **kwargs
    )
    server = RunningServer(app, free_port())
    await server.start()
    try:
        yield sample, server
    finally:
        await server.stop()


async def test_successful_transfer_finalises_a_bill_with_full_bytes(tmp_path):
    async with origin_stack(tmp_path) as (sample, server):
        async with httpx.AsyncClient(base_url=server.base_url, timeout=10) as client:
            response = await client.get("/restore-points/rp/blocks/0")
            assert response.status_code == 200
            bill_id = response.headers["x-origin-bill-id"]
            assert bill_id
            bill_response = await client.get(f"/bills/{bill_id}")
        assert bill_response.status_code == 200
        bill = bill_response.json()["bill"]
        assert bill["id"] == bill_id
        assert bill["status"] == "final"
        assert bill["completed"] is True
        assert bill["bytes_to_http"] == 4096
        assert bill["finalised_at"] is not None


async def test_truncated_transfer_still_gets_a_final_bill(tmp_path):
    """A broken stream must still leave a final bill with the bytes sent."""
    async with origin_stack(tmp_path, default_fault="truncate:1000") as (
        sample,
        server,
    ):
        async with httpx.AsyncClient(base_url=server.base_url, timeout=10) as client:
            response = await client.get("/restore-points/rp/blocks/0")
            # The truncated response still carries the bill id in its headers.
            bill_id = response.headers["x-origin-bill-id"]
            bill_response = await client.get(f"/bills/{bill_id}")
        bill = bill_response.json()["bill"]
        assert bill["status"] == "final"
        assert bill["completed"] is False
        assert bill["bytes_to_http"] == 1000


async def test_unknown_bill_returns_404(tmp_path):
    async with origin_stack(tmp_path) as (_sample, server):
        async with httpx.AsyncClient(base_url=server.base_url, timeout=10) as client:
            response = await client.get("/bills/bill-does-not-exist")
        assert response.status_code == 404
        assert response.json()["error"]["code"] == "bill_not_found"


async def test_each_fetch_gets_its_own_bill(tmp_path):
    """Re-fetching the same block is a separate transfer and a separate bill."""
    async with origin_stack(tmp_path) as (sample, server):
        async with httpx.AsyncClient(base_url=server.base_url, timeout=10) as client:
            first = await client.get("/restore-points/rp/blocks/0")
            second = await client.get("/restore-points/rp/blocks/0")
        assert first.headers["x-origin-bill-id"] != second.headers["x-origin-bill-id"]
        snapshot = server.app.state.bills.snapshot()
        assert snapshot == {"total": 2, "open": 0, "final": 2}


async def test_disconnected_client_still_finalises_the_bill(tmp_path):
    async with origin_stack(
        tmp_path, rate_bytes_per_sec=64 * 1024
    ) as (sample, server):
        reader, writer = await asyncio.open_connection("127.0.0.1", server.port)
        writer.write(
            f"GET /restore-points/rp/blocks/0 HTTP/1.1\r\n"
            f"Host: 127.0.0.1:{server.port}\r\n\r\n".encode()
        )
        await writer.drain()
        await asyncio.sleep(0.1)
        writer.transport.abort()
        with contextlib.suppress(Exception):
            await reader.read()
        # Give the server a moment to close the abandoned generator.
        await asyncio.sleep(0.1)
        bills = server.app.state.bills
        snapshot = bills.snapshot()
        assert snapshot["total"] == 1
        assert snapshot["final"] == 1
        bill = bills.list_bills()[0]
        assert bill.bytes_to_http > 0
        assert bill.status == "final"
