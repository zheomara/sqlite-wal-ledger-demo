"""Domain models for exact integer-cent ledger accounting."""

from dataclasses import dataclass
from enum import Enum
from typing import Optional


class EntryState(str, Enum):
    """Explicit lifecycle states separating pending estimates from settled cash."""

    PENDING = "pending"
    APPROVED = "approved"
    REJECTED = "rejected"
    PAID = "paid"


@dataclass
class LedgerEntry:
    """Single work/payment ledger record denominated strictly in integer cents."""

    source: str
    external_id: str
    title: str
    amount_cents: int
    state: EntryState = EntryState.PENDING
    notes: str = ""
    duration_seconds: int = 0
    created_at: Optional[str] = None
    resolved_at: Optional[str] = None
    db_id: Optional[int] = None

    @property
    def amount_usd_str(self) -> str:
        return f"${self.amount_cents / 100:.2f}"


@dataclass(frozen=True)
class LedgerSummary:
    """Exact integer-cent financial summary computed directly from SQLite state."""

    approved_gross_cents: int
    approved_net_cents: int
    pending_gross_cents: int
    withdrawn_net_cents: int
    withdrawable_cents: int
    avg_positive_payout_cents: int
    total_entries: int
