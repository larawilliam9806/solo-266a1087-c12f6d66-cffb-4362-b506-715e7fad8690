"""Near-store reads, verified origin fetches, and per-block single flight.

Semantics implemented here:

* A near block is used only when its size matches the manifest and its SHA-256
  matches.  Anything else (missing, unreadable, wrong length, wrong digest)
  counts as "not available locally" and falls through to the origin.
* The origin is consulted only after the egress ledger reserved the *whole*
  block.  If the balance cannot cover one full block the fetch is rejected
  before any bytes leave the box; near-store reads are unaffected.
* Concurrent requests for the same (restore point, block) share one in-flight
  origin fetch.  The fetch is not tied to the request that started it, so a
  disconnecting client cannot cancel it and the remaining waiters still get the
  result.  The origin bytes are paid for once per fetch, which is why waiters
  do not need their own reservation.
* A short origin body is rejected, the bytes that did arrive are charged, and
  the rest of the reservation is refunded.
* A complete body with the wrong digest is rejected, every byte read is
  charged, and nothing is handed to the client.
* Origin blocks are never written back into the near store.  The near store is
  restore media supplied out of band; the API only reads it.

Two settlement modes are supported (``app.config.Settings``):

* ``direct`` (default): the transfer is settled immediately against the bytes
  this process read, exactly like a single shared egress quota.
* ``bill``: every origin fetch is booked against the offsite source's own
  usage bill.  The block is delivered as soon as its checksum verifies, without
  waiting for the bill.  If the final bill is available it is settled once; if
  it is not (bill endpoint unreachable, transfer not finalised yet, origin
  predates bills) the whole reservation is held open as a settlement account
  for an operator to re-check later.  Re-fetching a block starts a new fetch,
  a new bill and a new account.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

import httpx

from common.manifest import BlockSpec, is_safe_component
from common.paths import resolve_within

from .accounts import RecheckResult, SettlementRegistry
from .budget import EgressLedger
from .errors import (
    AccountNotFound,
    OriginChecksumMismatch,
    OriginLengthMismatch,
    OriginTimeout,
    OriginTruncated,
    OriginUnavailable,
    QuotaExhausted,
)

logger = logging.getLogger(__name__)

ORIGIN_CHUNK_SIZE = 64 * 1024
SETTLEMENT_DIRECT = "direct"
SETTLEMENT_BILL = "bill"


@dataclass(frozen=True, slots=True)
class BlockPayload:
    body: bytes
    source: str  # "near" | "origin"
    origin_bill_id: str | None = None
    account_id: int | None = None


@dataclass(frozen=True, slots=True)
class OriginBillView:
    """The restore-side view of one offsite usage bill."""

    id: str
    bytes_to_http: int
    status: str  # "open" | "final"
    completed: bool

    @property
    def is_final(self) -> bool:
        return self.status == "final"


class NearStore:
    """Read-only access to blocks that are already on the local restore media."""

    def __init__(self, root: Path) -> None:
        self._root = root

    @property
    def root(self) -> Path:
        return self._root

    def path_for(self, restore_point: str, spec: BlockSpec) -> Path:
        if not is_safe_component(restore_point):
            raise ValueError("unsafe restore point")
        return resolve_within(self._root, f"{restore_point}/{spec.filename}")

    def read_verified(self, restore_point: str, spec: BlockSpec) -> bytes | None:
        """Return the block body iff it is present, correctly sized and hashed."""
        try:
            path = self.path_for(restore_point, spec)
        except ValueError as exc:
            logger.warning("near path for %s rejected: %s", restore_point, exc)
            return None
        try:
            size = path.stat().st_size
        except (FileNotFoundError, NotADirectoryError, IsADirectoryError):
            return None
        except OSError as exc:
            logger.warning("near block %s is unreadable: %s", path, exc)
            return None
        if size != spec.length:
            # Check before reading so an oversized rogue file is never loaded
            # into memory just to be rejected.
            logger.warning(
                "near block %s has %d bytes, manifest says %d; trying origin",
                path,
                size,
                spec.length,
            )
            return None
        try:
            data = path.read_bytes()
        except OSError as exc:
            logger.warning("near block %s is unreadable: %s", path, exc)
            return None
        if len(data) != spec.length:  # changed between stat and read
            return None
        if hashlib.sha256(data).hexdigest() != spec.sha256:
            logger.warning(
                "near block %s failed sha256 verification; trying origin", path
            )
            return None
        return data


class SingleFlight:
    """Runs at most one task per key, shared by every concurrent caller.

    A finished task is removed immediately so a later request starts a fresh
    fetch (there is no result cache, only in-flight de-duplication).  Tasks are
    owned by this table, not by any request task, therefore caller
    cancellation does not cancel the fetch.  Fetch exceptions are consumed by
    the done-callback so an abandoned fetch does not produce "exception was
    never retrieved" noise.
    """

    def __init__(self) -> None:
        self._tasks: dict[tuple[str, int], asyncio.Task] = {}

    def __len__(self) -> int:
        return len(self._tasks)

    def get_or_create(
        self,
        key: tuple[str, int],
        coro_factory: Callable[[], "asyncio.Future | asyncio.coroutines.Coroutine"],
    ) -> tuple[asyncio.Task, bool]:
        task = self._tasks.get(key)
        if task is not None and not task.done():
            return task, False

        task = asyncio.ensure_future(coro_factory())
        task.set_name(f"origin-fetch:{key[0]}:{key[1]}")
        self._tasks[key] = task

        def _finished(finished: asyncio.Task) -> None:
            if self._tasks.get(key) is finished:
                del self._tasks[key]
            if not finished.cancelled():
                # Consume the result; waiters get it independently.
                finished.exception()

        task.add_done_callback(_finished)
        return task, True


class OriginClient:
    """Streams one block from the offsite source over HTTP."""

    def __init__(
        self,
        base_url: str,
        *,
        timeout_seconds: float = 30.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._timeout = timeout_seconds
        self._transport = transport

    def block_url(self, restore_point: str, spec: BlockSpec) -> str:
        return f"{self._base_url}/restore-points/{restore_point}/blocks/{spec.index}"

    def bill_url(self, bill_id: str) -> str:
        return f"{self._base_url}/bills/{bill_id}"

    async def fetch_bill(self, bill_id: str) -> OriginBillView | None:
        """Re-check one origin usage bill.

        Returns the bill, or ``None`` when the origin cannot provide it
        (network error, non-200 response, malformed payload).  A bill whose
        transfer is still running answers with ``status == "open"``.
        """
        try:
            async with httpx.AsyncClient(
                timeout=httpx.Timeout(self._timeout),
                transport=self._transport,
                follow_redirects=False,
            ) as client:
                response = await client.get(self.bill_url(bill_id))
        except httpx.HTTPError as exc:
            logger.info("origin bill %s unreachable: %s", bill_id, exc)
            return None
        if response.status_code != 200:
            logger.info(
                "origin bill %s answered HTTP %d", bill_id, response.status_code
            )
            return None
        try:
            payload = response.json()["bill"]
            bytes_to_http = int(payload["bytes_to_http"])
            status = str(payload["status"])
            completed = bool(payload["completed"])
        except (KeyError, TypeError, ValueError) as exc:
            logger.warning("origin bill %s had an unreadable payload: %s", bill_id, exc)
            return None
        if bytes_to_http < 0 or status not in {"open", "final"}:
            logger.warning("origin bill %s contained invalid fields", bill_id)
            return None
        return OriginBillView(
            id=bill_id,
            bytes_to_http=bytes_to_http,
            status=status,
            completed=completed,
        )

    async def fetch_block(
        self,
        restore_point: str,
        spec: BlockSpec,
        *,
        on_bytes_read: Callable[[int], None],
        on_bill_id: Callable[[str], None] | None = None,
        chunk_size: int = ORIGIN_CHUNK_SIZE,
    ) -> bytes:
        """Fetch and verify one block, reporting bytes as they arrive.

        ``on_bytes_read`` is called synchronously for every chunk received so
        the caller can charge partial transfers even when the fetch fails.
        ``on_bill_id`` is called once the response headers expose the origin's
        usage bill id (bill-mode origins only).  At most ``spec.length`` bytes
        are accepted.  A short body raises ``OriginTruncated``; a full body
        with a bad digest raises ``OriginChecksumMismatch``.
        """
        url = self.block_url(restore_point, spec)
        buf = bytearray()
        try:
            async with httpx.AsyncClient(
                timeout=httpx.Timeout(self._timeout),
                transport=self._transport,
                follow_redirects=False,
            ) as client:
                async with client.stream("GET", url) as response:
                    if response.status_code != 200:
                        raise OriginUnavailable(
                            f"origin returned HTTP {response.status_code} for "
                            f"{restore_point} block {spec.index}"
                        )
                    bill_id = response.headers.get("x-origin-bill-id")
                    if bill_id and on_bill_id is not None:
                        on_bill_id(bill_id)
                    declared = response.headers.get("content-length")
                    if declared is not None:
                        try:
                            declared_length = int(declared)
                        except ValueError:
                            declared_length = None
                        if declared_length is not None and declared_length > spec.length:
                            raise OriginLengthMismatch(
                                f"origin announced {declared_length} bytes for "
                                f"{restore_point} block {spec.index}, manifest says "
                                f"{spec.length}"
                            )

                    overflow = False
                    async for chunk in response.aiter_bytes(chunk_size):
                        if not chunk:
                            continue
                        remaining = spec.length - len(buf)
                        if remaining > 0:
                            take = chunk[:remaining]
                            buf.extend(take)
                            on_bytes_read(len(take))
                            chunk = chunk[remaining:]
                        if chunk:
                            # Anything past the manifest length means this is
                            # not the block we asked for.  Stop reading and
                            # reject; only bytes we took are charged.
                            overflow = True
                            break
                    if overflow:
                        raise OriginLengthMismatch(
                            f"origin sent more than {spec.length} bytes for "
                            f"{restore_point} block {spec.index}"
                        )
        except (OriginUnavailable, OriginLengthMismatch):
            raise
        except httpx.TimeoutException as exc:
            raise OriginTimeout(
                f"origin timed out fetching {restore_point} block {spec.index}"
            ) from exc
        except httpx.HTTPError as exc:
            if len(buf) < spec.length:
                # Some HTTP stacks surface a prematurely closed stream as a
                # protocol error rather than a clean EOF.
                raise OriginTruncated(
                    f"origin stream for {restore_point} block {spec.index} ended "
                    f"after {len(buf)} of {spec.length} bytes"
                ) from exc
            raise OriginUnavailable(
                f"origin request failed for {restore_point} block {spec.index}: {exc}"
            ) from exc

        if len(buf) != spec.length:
            raise OriginTruncated(
                f"origin sent {len(buf)} of {spec.length} bytes for "
                f"{restore_point} block {spec.index}"
            )

        digest = hashlib.sha256(buf).hexdigest()
        if digest != spec.sha256:
            raise OriginChecksumMismatch(
                f"origin block {restore_point}/{spec.index} failed sha256: "
                f"expected {spec.sha256}, got {digest}"
            )
        return bytes(buf)


class RestoreService:
    """Combines near reads, budget accounting and de-duplicated origin fetches."""

    def __init__(
        self,
        *,
        near_store: NearStore,
        ledger: EgressLedger,
        origin: OriginClient,
        settlement_mode: str = SETTLEMENT_DIRECT,
        registry: SettlementRegistry | None = None,
    ) -> None:
        if settlement_mode not in {SETTLEMENT_DIRECT, SETTLEMENT_BILL}:
            raise ValueError(f"unknown settlement mode {settlement_mode!r}")
        self.near_store = near_store
        self.ledger = ledger
        self.origin = origin
        self.settlement_mode = settlement_mode
        self.registry = registry if registry is not None else SettlementRegistry()
        self._single_flight = SingleFlight()

    @property
    def in_flight_fetches(self) -> int:
        return len(self._single_flight)

    async def get_block(self, restore_point: str, spec: BlockSpec) -> BlockPayload:
        near_body = await asyncio.to_thread(
            self.near_store.read_verified, restore_point, spec
        )
        if near_body is not None:
            return BlockPayload(body=near_body, source="near")
        return await self._fetch_shared(restore_point, spec)

    async def recheck_account(self, account_id: int) -> RecheckResult:
        """Re-query the origin bill behind one open settlement account.

        Settled accounts answer idempotently without touching the origin or the
        ledger.  An open account is settled at most once: the first final bill
        closes its reservation, later re-checks just report the stored result.
        """
        account = self.registry.get(account_id)
        if account is None:
            raise AccountNotFound(f"no settlement account with id {account_id}")
        if account.status == "settled":
            return RecheckResult(
                account=account,
                settled_now=False,
                bill_available=True,
                final_bytes=account.charged_bytes,
                note="account already settled",
            )
        if not account.origin_bill_id:
            note = "origin provided no bill id for this transfer"
            updated = self.registry.mark_recheck_attempt(account.id, note=note)
            return RecheckResult(
                account=updated, settled_now=False, bill_available=False, note=note
            )

        bill = await self.origin.fetch_bill(account.origin_bill_id)
        if bill is None:
            note = "origin bill endpoint unavailable"
            updated = self.registry.mark_recheck_attempt(account.id, note=note)
            return RecheckResult(
                account=updated, settled_now=False, bill_available=False, note=note
            )
        if not bill.is_final:
            note = f"origin bill still {bill.status}"
            updated = self.registry.mark_recheck_attempt(account.id, note=note)
            return RecheckResult(
                account=updated,
                settled_now=False,
                bill_available=True,
                final_bytes=None,
                note=note,
            )

        # The bill is final.  Cap at the reservation: the provider cannot bill
        # more bytes than the block we reserved for.
        charged = min(bill.bytes_to_http, account.reserved_bytes)
        if not self.ledger.is_open(account.ticket):
            # Defensive: the registry only settles open accounts, and ledger
            # tickets are one-shot.  Never settle twice.
            updated = self.registry.mark_recheck_attempt(
                account.id, note="ledger ticket already closed"
            )
            return RecheckResult(
                account=updated,
                settled_now=False,
                bill_available=True,
                final_bytes=charged,
                note="ledger ticket already closed",
            )
        self.ledger.settle(
            account.ticket, account.reserved_bytes, charged_bytes=charged
        )
        updated = self.registry.mark_settled(
            account.id,
            charged_bytes=charged,
            note=f"settled from origin bill {account.origin_bill_id}",
        )
        return RecheckResult(
            account=updated,
            settled_now=True,
            bill_available=True,
            final_bytes=charged,
        )

    async def _fetch_shared(
        self, restore_point: str, spec: BlockSpec
    ) -> BlockPayload:
        task, _created = self._single_flight.get_or_create(
            (restore_point, spec.index),
            lambda: self._origin_fetch(restore_point, spec),
        )
        # The shared task owns the origin connection.  Shielding it means a
        # cancelled waiter (client disconnected) only abandons its own await;
        # the fetch keeps running and every other waiter still gets the block.
        return await asyncio.shield(task)

    async def _origin_fetch(
        self, restore_point: str, spec: BlockSpec
    ) -> BlockPayload:
        ticket = self.ledger.reserve(spec.length)
        if ticket is None:
            raise QuotaExhausted(
                "egress budget cannot cover one full block; refusing origin fetch",
                extra={
                    "block_bytes": spec.length,
                    **self.ledger.snapshot().to_dict(),
                },
            )

        read_total = 0
        bill_id: str | None = None

        def on_bytes_read(count: int) -> None:
            nonlocal read_total
            read_total += count

        def on_bill_id(received: str) -> None:
            nonlocal bill_id
            bill_id = received

        try:
            fetch_kwargs: dict[str, object] = {"on_bytes_read": on_bytes_read}
            if self.settlement_mode == SETTLEMENT_BILL:
                # Passed only in bill mode so simpler fakes (and older origin
                # client doubles) keep working with the original signature.
                fetch_kwargs["on_bill_id"] = on_bill_id
            body = await self.origin.fetch_block(
                restore_point, spec, **fetch_kwargs
            )
        except asyncio.CancelledError:
            # Account before propagating so cancellation cannot leak quota.
            await self._settle_failed_fetch(
                restore_point, spec, ticket, read_total, bill_id
            )
            raise
        except BaseException as exc:
            # Broken stream, bad digest, timeout, HTTP error: charge the bytes
            # that actually arrived (direct mode), or park the reservation on
            # the origin bill (bill mode).  Never swallow the failure.
            await self._settle_failed_fetch(
                restore_point, spec, ticket, read_total, bill_id, error=exc
            )
            raise
        else:
            if self.settlement_mode == SETTLEMENT_BILL:
                account = await self._settle_against_bill(
                    restore_point, spec, ticket, read_total, bill_id
                )
                return BlockPayload(
                    body=body,
                    source="origin",
                    origin_bill_id=bill_id,
                    account_id=account.id,
                )
            # A complete block was read; it is charged in full even if the
            # client later disconnects before delivery.
            self.ledger.settle(ticket, spec.length, charged_bytes=spec.length)
            return BlockPayload(body=body, source="origin", origin_bill_id=bill_id)

    async def _settle_failed_fetch(
        self,
        restore_point: str,
        spec: BlockSpec,
        ticket: int,
        read_total: int,
        bill_id: str | None,
        *,
        error: BaseException | None = None,
    ) -> None:
        charged = min(read_total, spec.length)
        if self.settlement_mode == SETTLEMENT_DIRECT:
            self.ledger.settle(ticket, spec.length, charged_bytes=charged)
            return
        # Bill mode: a failed transfer never settles itself, even if the
        # provider's bill already looks final.  The whole reservation is held
        # until an operator explicitly re-checks the account; that is the only
        # point at which final usage may be charged.
        reason = (
            f"fetch failed: {type(error).__name__}"
            if error is not None
            else "fetch cancelled"
        )
        await self._park_open_account(
            restore_point,
            spec,
            ticket,
            read_total=read_total,
            bill_id=bill_id,
            note=f"{reason}; full reservation held pending operator recheck",
        )

    async def _settle_against_bill(
        self,
        restore_point: str,
        spec: BlockSpec,
        ticket: int,
        read_total: int,
        bill_id: str | None,
        *,
        note: str | None = None,
    ):
        """Settle a successful fetch immediately on a final origin bill.

        Delivery does not wait on billing beyond this one quick re-query.  When
        the final bill is available the reservation closes at once and the
        returned account is already settled.  When it cannot be obtained (no
        bill id, bill endpoint unreachable, transfer still open at the origin)
        the *whole* reservation stays on hold and an open account is returned;
        the locally observed byte count is recorded for diagnostics but is
        never used as the billed amount.
        """
        bill = await self.origin.fetch_bill(bill_id) if bill_id else None
        if bill is not None and bill.is_final:
            charged = min(bill.bytes_to_http, spec.length)
            self.ledger.settle(ticket, spec.length, charged_bytes=charged)
            reason = note or f"settled immediately from origin bill {bill_id}"
            account = self.registry.open_account(
                ticket=ticket,
                restore_point=restore_point,
                block_index=spec.index,
                reserved_bytes=spec.length,
                origin_bill_id=bill_id,
                observed_bytes=read_total,
                note=reason,
            )
            # The ledger ticket is already closed; mark the account with the
            # final usage so operators see the complete history.
            return self.registry.mark_settled(
                account.id, charged_bytes=charged, note=reason
            )

        if bill_id is None:
            reason = "origin provided no bill id; full reservation held"
        elif bill is None:
            reason = "origin bill unavailable; full reservation held"
        else:
            reason = f"origin bill still {bill.status}; full reservation held"
        return await self._park_open_account(
            restore_point,
            spec,
            ticket,
            read_total=read_total,
            bill_id=bill_id,
            note=note or reason,
        )

    async def _park_open_account(
        self,
        restore_point: str,
        spec: BlockSpec,
        ticket: int,
        *,
        read_total: int,
        bill_id: str | None,
        note: str,
    ):
        """Hold the whole reservation as an open settlement account.

        The ledger ticket deliberately stays open: no settle/refund call
        happens, so the entire block reservation remains on hold until an
        operator re-check succeeds.
        """
        return self.registry.open_account(
            ticket=ticket,
            restore_point=restore_point,
            block_index=spec.index,
            reserved_bytes=spec.length,
            origin_bill_id=bill_id,
            observed_bytes=read_total,
            note=note,
        )
