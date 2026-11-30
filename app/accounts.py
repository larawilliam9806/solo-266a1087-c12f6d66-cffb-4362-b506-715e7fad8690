"""Settlement accounts for bill-mode origin fetches.

In ``bill`` settlement mode an origin fetch is paid against the offsite
provider's own usage bill rather than against the bytes this process counted
locally.  Every fetch still reserves a whole block up front; when the final
bill cannot be obtained (the bill endpoint is unreachable or the transfer has
not been finalised yet) the *whole* reservation stays on hold and an open
account records why.  An operator later asks the service to re-check the
origin bill; once the final usage is known the matching bytes are charged and
the unused part of the reservation is returned.

Accounts live in process memory only: they describe reservations held by this
single service run and disappear when the process exits, exactly like the
egress ledger itself.  The methods are synchronous for the same reason the
ledger's are: the API is one asyncio worker, so plain method calls are atomic
with respect to other requests and cannot be interrupted halfway through a
settlement.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timezone
from typing import Any, Literal

AccountStatus = Literal["open", "settled"]


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(frozen=True, slots=True)
class SettlementAccount:
    """One origin fetch whose final bill is (or was) awaited.

    ``reserved_bytes`` is the whole-block reservation held against the ledger.
    For an open account every reserved byte remains on hold.  A settled account
    records how many bytes the final origin bill charged and how much headroom
    was returned.
    """

    id: int
    ticket: int
    restore_point: str
    block_index: int
    reserved_bytes: int
    origin_bill_id: str | None
    status: AccountStatus
    observed_bytes: int
    created_at: datetime
    settled_at: datetime | None = None
    charged_bytes: int = 0
    refunded_bytes: int = 0
    last_recheck: datetime | None = None
    recheck_attempts: int = 0
    note: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "ticket": self.ticket,
            "restore_point": self.restore_point,
            "block_index": self.block_index,
            "reserved_bytes": self.reserved_bytes,
            "origin_bill_id": self.origin_bill_id,
            "status": self.status,
            "observed_bytes": self.observed_bytes,
            "charged_bytes": self.charged_bytes,
            "refunded_bytes": self.refunded_bytes,
            "recheck_attempts": self.recheck_attempts,
            "note": self.note,
            "created_at": self.created_at.isoformat(),
            "last_recheck": (
                self.last_recheck.isoformat() if self.last_recheck else None
            ),
            "settled_at": self.settled_at.isoformat() if self.settled_at else None,
        }


@dataclass(frozen=True, slots=True)
class RecheckResult:
    """What one re-check attempt did."""

    account: SettlementAccount
    settled_now: bool
    bill_available: bool
    final_bytes: int | None = None
    note: str | None = None


class SettlementRegistry:
    """In-memory collection of settlement accounts for one service run."""

    def __init__(self) -> None:
        self._accounts: dict[int, SettlementAccount] = {}
        self._next_id = 1

    def open_account(
        self,
        *,
        ticket: int,
        restore_point: str,
        block_index: int,
        reserved_bytes: int,
        origin_bill_id: str | None,
        observed_bytes: int,
        note: str | None = None,
    ) -> SettlementAccount:
        account_id = self._next_id
        self._next_id += 1
        account = SettlementAccount(
            id=account_id,
            ticket=ticket,
            restore_point=restore_point,
            block_index=block_index,
            reserved_bytes=reserved_bytes,
            origin_bill_id=origin_bill_id,
            status="open",
            observed_bytes=observed_bytes,
            created_at=_utc_now(),
            note=note,
        )
        self._accounts[account_id] = account
        return account

    def get(self, account_id: int) -> SettlementAccount | None:
        return self._accounts.get(account_id)

    def list_accounts(
        self, status: AccountStatus | None = None
    ) -> list[SettlementAccount]:
        accounts = sorted(self._accounts.values(), key=lambda item: item.id)
        if status is not None:
            accounts = [item for item in accounts if item.status == status]
        return accounts

    def counts(self) -> dict[str, int]:
        open_count = sum(
            1 for item in self._accounts.values() if item.status == "open"
        )
        return {
            "total": len(self._accounts),
            "open": open_count,
            "settled": len(self._accounts) - open_count,
        }

    def mark_recheck_attempt(
        self, account_id: int, note: str | None = None
    ) -> SettlementAccount:
        """Record that an operator re-check happened, even if it found nothing."""
        current = self._accounts[account_id]
        updated = replace(
            current,
            last_recheck=_utc_now(),
            recheck_attempts=current.recheck_attempts + 1,
            note=note if note is not None else current.note,
        )
        self._accounts[account_id] = updated
        return updated

    def mark_settled(
        self, account_id: int, *, charged_bytes: int, note: str | None = None
    ) -> SettlementAccount:
        """Close an open account with its final usage.

        A settled account is never reopened, so repeated re-checks of the same
        transfer are idempotent and cannot settle it twice.
        """
        current = self._accounts[account_id]
        if current.status == "settled":
            return current
        if charged_bytes < 0 or charged_bytes > current.reserved_bytes:
            raise ValueError("charged_bytes must be within [0, reserved_bytes]")
        updated = replace(
            current,
            status="settled",
            charged_bytes=charged_bytes,
            refunded_bytes=current.reserved_bytes - charged_bytes,
            settled_at=_utc_now(),
            last_recheck=_utc_now(),
            recheck_attempts=current.recheck_attempts + 1,
            note=note if note is not None else current.note,
        )
        self._accounts[account_id] = updated
        return updated
