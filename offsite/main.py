"""Local stand-in for the offsite backup source.

Serves the same ``<restore-point>/<NNNNNN>.blk`` layout as the restore API's
near store, so compose can point it at the sample data directory.  Optional
fault injection lets operators rehearse broken-stream and bad-checksum
handling; it is only honoured when ``GSB_ORIGIN_ALLOW_FAULTS=1``.

Every block transfer opens a usage bill.  The bill counts the block bytes the
source actually hands to its HTTP layer: the counter is advanced right before
each chunk is yielded to the ASGI server and finalised in a ``finally`` block,
so a truncated stream, a client disconnecting mid-transfer or any other
interruption still leaves a final bill behind.  The restore API settles its
own egress reservation against those bills via ``GET /bills/{bill_id}``.
Bills are kept in process memory for the lifetime of this source process.
"""

from __future__ import annotations

import asyncio
import os
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import AsyncIterator, Literal, cast

from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse, StreamingResponse

from common.manifest import BackupManifest, load_manifest
from common.paths import resolve_within

FaultMode = Literal["truncate", "corrupt"]

STREAM_CHUNK = 64 * 1024


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(frozen=True, slots=True)
class OriginBill:
    """The offsite source's own record of one block transfer.

    ``bytes_to_http`` counts bytes that were handed to the HTTP layer (yielded
    into the streaming response), including bytes the restore side may never
    finish reading if the connection breaks afterwards.  ``status`` is
    ``open`` while the response body is still being produced and becomes
    ``final`` exactly once when the stream generator finishes or is closed.
    """

    id: str
    restore_point: str
    block_index: int
    bytes_to_http: int
    status: Literal["open", "final"]
    completed: bool
    created_at: datetime
    finalised_at: datetime | None = None

    def to_dict(self) -> dict[str, object]:
        return {
            "id": self.id,
            "restore_point": self.restore_point,
            "block_index": self.block_index,
            "bytes_to_http": self.bytes_to_http,
            "status": self.status,
            "completed": self.completed,
            "created_at": self.created_at.isoformat(),
            "finalised_at": (
                self.finalised_at.isoformat() if self.finalised_at else None
            ),
        }


class BillRegistry:
    """Process-memory usage bills, one per block transfer."""

    def __init__(self) -> None:
        self._bills: dict[str, OriginBill] = {}
        self._next_id = 1

    def open(self, restore_point: str, block_index: int) -> OriginBill:
        bill_id = f"bill-{self._next_id:08d}"
        self._next_id += 1
        bill = OriginBill(
            id=bill_id,
            restore_point=restore_point,
            block_index=block_index,
            bytes_to_http=0,
            status="open",
            completed=False,
            created_at=_utc_now(),
        )
        self._bills[bill_id] = bill
        return bill

    def add_bytes(self, bill_id: str, count: int) -> None:
        current = self._bills[bill_id]
        self._bills[bill_id] = replace(
            current, bytes_to_http=current.bytes_to_http + count
        )

    def finalise(self, bill_id: str, *, completed: bool) -> OriginBill:
        current = self._bills[bill_id]
        if current.status == "final":
            return current
        finalised = replace(
            current,
            status="final",
            completed=completed,
            finalised_at=_utc_now(),
        )
        self._bills[bill_id] = finalised
        return finalised

    def get(self, bill_id: str) -> OriginBill | None:
        return self._bills.get(bill_id)

    def list_bills(self) -> list[OriginBill]:
        return [self._bills[key] for key in sorted(self._bills)]

    def snapshot(self) -> dict[str, int]:
        return {
            "total": len(self._bills),
            "open": sum(1 for bill in self._bills.values() if bill.status == "open"),
            "final": sum(
                1 for bill in self._bills.values() if bill.status == "final"
            ),
        }


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name, "")
    if raw == "":
        return default
    try:
        return max(0, int(raw, 10))
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer") from exc


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name, "")
    if raw == "":
        return default
    try:
        return max(0.0, float(raw))
    except ValueError as exc:
        raise ValueError(f"{name} must be a number") from exc


def _error(status: int, code: str, message: str) -> JSONResponse:
    return JSONResponse(
        status_code=status, content={"error": {"code": code, "message": message}}
    )


def _parse_default_fault(raw: str) -> tuple[str | None, int]:
    """Parse ``corrupt`` or ``truncate:<bytes>``; anything else is ignored."""
    value = raw.strip().lower()
    if value == "corrupt":
        return "corrupt", 0
    if value.startswith("truncate:"):
        try:
            cut_after = int(value.split(":", 1)[1], 10)
        except ValueError:
            return None, 0
        return "truncate", max(0, cut_after)
    return None, 0


def create_app(
    *,
    root: Path | None = None,
    manifest: BackupManifest | None = None,
    rate_bytes_per_sec: int | None = None,
    delay_seconds: float | None = None,
    allow_faults: bool | None = None,
    default_fault: str | None = None,
) -> FastAPI:
    """Build the origin app.

    Arguments default to the ``GSB_ORIGIN_*`` environment variables; the
    explicit arguments exist for tests.  ``default_fault`` (env
    ``GSB_ORIGIN_FAULT``) applies a fault to every block request, which lets
    operators drill broken-data handling through the restore API even though
    the API never forwards the query parameters.
    """
    if root is None:
        root = Path(os.environ.get("GSB_ORIGIN_ROOT", "/data/origin"))
    if manifest is None:
        manifest = load_manifest(
            os.environ.get("GSB_MANIFEST_PATH", "/data/manifest.json")
        )
    if rate_bytes_per_sec is None:
        rate_bytes_per_sec = _env_int("GSB_ORIGIN_RATE_BYTES_PER_SEC", 0)
    if delay_seconds is None:
        delay_seconds = _env_float("GSB_ORIGIN_DELAY_SECONDS", 0.0)
    if allow_faults is None:
        allow_faults = os.environ.get("GSB_ORIGIN_ALLOW_FAULTS", "0") == "1"
    if default_fault is None:
        default_fault = os.environ.get("GSB_ORIGIN_FAULT", "")
    env_fault, env_cut_after = _parse_default_fault(default_fault)

    app = FastAPI(title="GSB Offsite Block Source", version="1.0.0")
    app.state.manifest = manifest
    app.state.bills = BillRegistry()

    @app.get("/healthz")
    async def healthz() -> dict[str, object]:
        return {
            "status": "ok",
            "role": "origin",
            "restore_points": len(manifest.restore_points),
            "fault_injection": allow_faults,
            "default_fault": default_fault or None,
            "bills": app.state.bills.snapshot(),
        }

    @app.get("/bills/{bill_id}")
    async def get_bill(bill_id: str) -> JSONResponse:
        """Re-check the final usage bill of one block transfer.

        A transfer still in progress answers with ``status == "open"``; the
        restore side only settles against a ``final`` bill.
        """
        bill = app.state.bills.get(bill_id)
        if bill is None:
            return _error(
                404,
                "bill_not_found",
                f"no origin bill with id {bill_id!r}",
            )
        return JSONResponse(status_code=200, content={"bill": bill.to_dict()})

    @app.get(
        "/restore-points/{restore_point}/blocks/{block_index}",
        response_model=None,
    )
    async def get_block(
        restore_point: str,
        block_index: int,
        request: Request,
        fault: FaultMode | None = Query(default=None),
        cut_after: int = Query(default=0, ge=0),
    ) -> StreamingResponse | JSONResponse:
        try:
            spec = manifest.require_block(restore_point, block_index)
        except KeyError:
            return _error(
                404,
                "block_not_found",
                f"no block {block_index} for restore point {restore_point!r}",
            )

        try:
            path = resolve_within(root, f"{restore_point}/{spec.filename}")
            data = path.read_bytes()
        except (OSError, ValueError):
            return _error(
                404,
                "block_unavailable",
                f"origin has no file for block {block_index}",
            )
        if len(data) != spec.length:
            return _error(
                500,
                "origin_block_size_mismatch",
                "origin file does not match the manifest",
            )

        if allow_faults and fault is not None:
            effective_fault: FaultMode | None = fault
            effective_cut_after = cut_after
        else:
            effective_fault = cast("FaultMode | None", env_fault)
            effective_cut_after = (
                env_cut_after if effective_fault == "truncate" else cut_after
            )

        # One bill per actual origin fetch.  It is opened before any block body
        # is produced and finalised exactly once when the stream ends, so a
        # truncated or client-aborted transfer still gets a final byte count.
        bills: BillRegistry = app.state.bills
        bill = bills.open(restore_point, block_index)

        async def stream() -> AsyncIterator[bytes]:
            payload = bytearray(data)
            if effective_fault == "corrupt" and payload:
                payload[-1] ^= 0xFF

            delivered = 0
            completed = False
            try:
                for offset in range(0, len(payload), STREAM_CHUNK):
                    piece = bytes(payload[offset : offset + STREAM_CHUNK])
                    if effective_fault == "truncate" and effective_cut_after:
                        allowed = max(0, effective_cut_after - delivered)
                        if allowed:
                            sent = piece[:allowed]
                            # Count what is handed to the HTTP layer, even if
                            # the peer stops reading immediately afterwards.
                            bills.add_bytes(bill.id, len(sent))
                            yield sent
                        # End the HTTP body early without declaring a length, so
                        # the client observes a broken stream (short read).
                        return
                    bills.add_bytes(bill.id, len(piece))
                    yield piece
                    delivered += len(piece)
                    if offset + STREAM_CHUNK < len(payload):
                        if rate_bytes_per_sec:
                            await asyncio.sleep(len(piece) / rate_bytes_per_sec)
                        elif delay_seconds:
                            await asyncio.sleep(delay_seconds)
                completed = True
            finally:
                # Generator close (client disconnect, broken stream, server
                # shutdown) also runs this: the final usage is never lost.
                bills.finalise(bill.id, completed=completed)

        truncated = effective_fault == "truncate" and effective_cut_after > 0
        headers = {
            "X-Block-Sha256": spec.sha256,
            "X-Origin-Bill-Id": bill.id,
        }
        if not truncated:
            # A truncated stream must not announce the full length: the server
            # needs to be able to close early.
            headers["Content-Length"] = str(len(data))
        return StreamingResponse(
            stream(), media_type="application/octet-stream", headers=headers
        )

    return app
