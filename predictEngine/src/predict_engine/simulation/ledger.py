from __future__ import annotations

from typing import Annotated

from pydantic import Field

from predict_engine.data.contracts import FrozenModel, UtcDateTime

Finite = Annotated[float, Field(allow_inf_nan=False)]


class LedgerRow(FrozenModel):
    fold_id: str
    path_id: str
    horizon_minutes: int
    instrument: str
    event_time: UtcDateTime
    q_before: Finite
    q_after: Finite
    cause: str
    role: str | None = None
    condition: tuple[str, ...] = ()
    warnings: tuple[str, ...] = ()
    execution_price: Finite | None = None
    turnover: Finite = 0
    cost: Finite = 0
    market_pnl: Finite = 0
    funding_pnl: Finite = 0
    net_pnl: Finite = 0
    expiry: UtcDateTime | None = None
    reasons: tuple[str, ...] = ()
    economic_complete: bool = True
    evidence_context: tuple[str, ...] = ()
    affected_start: UtcDateTime | None = None
    affected_end: UtcDateTime | None = None


class EquityRow(FrozenModel):
    event_time: UtcDateTime
    equity: Finite | None
    known_equity: Finite
    pre_funding_equity: Finite
    economic_complete: bool
    market_pnl: Finite
    cost: Finite
    funding_pnl: Finite
    net_pnl: Finite | None
    reason: str


class ReplayResult(FrozenModel):
    ledger: tuple[LedgerRow, ...]
    equity: tuple[EquityRow, ...]
    omissions: tuple[LedgerRow, ...]
    reason_counts: dict[str, int]
    market_pnl: Finite | None
    cost: Finite
    funding_pnl: Finite | None
    known_market_pnl: Finite
    known_funding_pnl: Finite
    net_pnl: Finite | None
    reconciliation_error: Finite
    final_positions: dict[str, int]
    complete: bool
    net_evaluable: bool
    economic_complete: bool
    accounting_status: str
    support_status: str
    prediction_count: int
    decision_count: int
    completed_trades: int
