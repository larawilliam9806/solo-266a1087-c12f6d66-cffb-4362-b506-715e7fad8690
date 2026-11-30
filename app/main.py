"""FastAPI application for block-wise restore from a local near store.

Wire protocol (one block per request)::

    GET /restore-points/{restore_point}/blocks/{block_index}

The response body is the raw, verified block.  ``X-Block-Source`` says whether
it came from ``near`` or ``origin``; failures are JSON objects of the form
``{"error": {"code": ..., "message": ..., ...}}``.
"""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import AsyncIterator

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response

from common.manifest import BackupManifest, BlockSpec, load_manifest

from .accounts import SettlementRegistry
from .budget import EgressLedger
from .config import Settings
from .errors import (
    InvalidAccountFilter,
    BlockNotFound,
    RestoreError,
    RestorePointNotFound,
)
from .store import NearStore, OriginClient, RestoreService

logger = logging.getLogger(__name__)


@dataclass
class Runtime:
    settings: Settings
    manifest: BackupManifest
    ledger: EgressLedger
    registry: SettlementRegistry
    service: RestoreService


def block_spec_or_404(
    manifest: BackupManifest, restore_point: str, index: int
) -> BlockSpec:
    try:
        return manifest.require_block(restore_point, index)
    except KeyError as exc:
        if restore_point not in manifest.restore_points:
            raise RestorePointNotFound(
                f"unknown restore point {restore_point!r}"
            ) from exc
        raise BlockNotFound(
            f"restore point {restore_point!r} has no block {index}"
        ) from exc


def build_runtime(
    settings: Settings,
    manifest: BackupManifest,
    origin_transport: httpx.AsyncBaseTransport | None = None,
) -> Runtime:
    ledger = EgressLedger(settings.origin_budget_bytes)
    registry = SettlementRegistry()
    service = RestoreService(
        near_store=NearStore(settings.near_root),
        ledger=ledger,
        origin=OriginClient(
            settings.origin_base_url,
            timeout_seconds=settings.origin_timeout_seconds,
            transport=origin_transport,
        ),
        settlement_mode=settings.origin_settlement_mode,
        registry=registry,
    )
    return Runtime(
        settings=settings,
        manifest=manifest,
        ledger=ledger,
        registry=registry,
        service=service,
    )


def create_app(
    *,
    settings: Settings | None = None,
    manifest: BackupManifest | None = None,
    origin_transport: httpx.AsyncBaseTransport | None = None,
) -> FastAPI:
    """Build the restore API.

    The manifest is read when the application starts, so a missing or invalid
    manifest fails the container's startup instead of every request.  Tests
    may pass a pre-parsed ``manifest`` and a mock ``origin_transport``.
    """

    settings = settings or Settings.from_env()

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncIterator[None]:
        loaded_manifest = manifest or load_manifest(settings.manifest_path)
        runtime = build_runtime(settings, loaded_manifest, origin_transport)
        application.state.runtime = runtime
        logger.info(
            "restore API ready: %d restore point(s), budget %d bytes, "
            "settlement mode %s, near store %s, origin %s",
            len(loaded_manifest.restore_points),
            settings.origin_budget_bytes,
            settings.origin_settlement_mode,
            settings.near_root,
            settings.origin_base_url,
        )
        try:
            yield
        finally:
            application.state.runtime = None

    app = FastAPI(
        title="GSB Block Restore API",
        version="1.0.0",
        description=(
            "Serves backup blocks by restore point and block index. A block is "
            "read from the near store when it verifies; otherwise it is "
            "streamed from the offsite source under a shared egress budget."
        ),
        lifespan=lifespan,
    )
    app.state.runtime = None

    def runtime(request: Request) -> Runtime:
        current = request.app.state.runtime
        if current is None:  # pragma: no cover - requests only after startup
            raise RuntimeError("application is not started")
        return current

    @app.exception_handler(RestoreError)
    async def restore_error_handler(
        request: Request, exc: RestoreError
    ) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code, content={"error": exc.as_error_object()}
        )

    @app.get("/healthz", tags=["ops"])
    async def healthz(request: Request) -> dict[str, str]:
        rt = runtime(request)
        return {
            "status": "ok",
            "origin": rt.settings.origin_base_url,
            "settlement_mode": rt.settings.origin_settlement_mode,
        }

    @app.get("/budget", tags=["ops"])
    async def budget(request: Request) -> dict[str, int]:
        return runtime(request).ledger.snapshot().to_dict()

    @app.get("/accounts", tags=["settlement"])
    async def list_accounts(
        request: Request, status: str | None = None
    ) -> dict[str, object]:
        """List settlement accounts (this service run only, in-memory).

        Pass ``?status=open`` for the pending accounts operators must re-check,
        or ``?status=settled`` for the closed ones.
        """
        rt = runtime(request)
        if status is not None and status not in {"open", "settled"}:
            raise InvalidAccountFilter(
                f"status must be 'open' or 'settled', got {status!r}"
            )
        accounts = rt.registry.list_accounts(status)  # type: ignore[arg-type]
        return {
            "settlement_mode": rt.settings.origin_settlement_mode,
            "counts": rt.registry.counts(),
            "budget": rt.ledger.snapshot().to_dict(),
            "accounts": [account.to_dict() for account in accounts],
        }

    @app.post("/accounts/{account_id}/recheck", tags=["settlement"])
    async def recheck_account(
        account_id: int, request: Request
    ) -> dict[str, object]:
        """Re-query the offsite bill behind one settlement account.

        Idempotent: an already settled account is returned untouched.  When the
        final bill is found, its byte usage is charged against the held
        reservation and the unused headroom is returned to the budget.
        """
        rt = runtime(request)
        result = await rt.service.recheck_account(account_id)
        return {
            "settled_now": result.settled_now,
            "bill_available": result.bill_available,
            "final_bytes": result.final_bytes,
            "note": result.note,
            "account": result.account.to_dict(),
            "budget": rt.ledger.snapshot().to_dict(),
        }

    @app.get("/restore-points", tags=["restore"])
    async def list_restore_points(request: Request) -> dict[str, object]:
        loaded = runtime(request).manifest
        return {
            "restore_points": [
                {
                    "id": point.id,
                    "description": point.description,
                    "blocks": len(point.blocks),
                }
                for point in sorted(
                    loaded.restore_points.values(), key=lambda p: p.id
                )
            ]
        }

    @app.get("/restore-points/{restore_point}", tags=["restore"])
    async def get_restore_point(restore_point: str, request: Request) -> dict[str, object]:
        loaded = runtime(request).manifest
        try:
            point = loaded.require_restore_point(restore_point)
        except KeyError:
            raise RestorePointNotFound(f"unknown restore point {restore_point!r}")
        return point.to_dict()

    @app.get(
        "/restore-points/{restore_point}/blocks/{block_index}", tags=["restore"]
    )
    async def get_block(
        restore_point: str, block_index: int, request: Request
    ) -> Response:
        rt = runtime(request)
        spec = block_spec_or_404(rt.manifest, restore_point, block_index)
        payload = await rt.service.get_block(restore_point, spec)
        budget_remaining = str(rt.ledger.snapshot().remaining_bytes)
        headers = {
            "Content-Length": str(len(payload.body)),
            "X-Restore-Point": restore_point,
            "X-Block-Index": str(spec.index),
            "X-Block-Source": payload.source,
            "X-Block-Sha256": spec.sha256,
            "X-Budget-Remaining-Bytes": budget_remaining,
        }
        if payload.origin_bill_id is not None:
            headers["X-Origin-Bill-Id"] = payload.origin_bill_id
        if payload.account_id is not None:
            headers["X-Settlement-Account-Id"] = str(payload.account_id)
        return Response(
            content=payload.body,
            media_type="application/octet-stream",
            headers=headers,
        )

    return app


# ``uvicorn app.main:app`` needs the settings from the environment; importing
# the module outside a configured deployment is done through ``create_app``.
app = create_app()
