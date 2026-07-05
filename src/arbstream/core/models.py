from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Optional


@dataclass
class Quote:
    exchange: str
    symbol: str
    bid: Decimal
    ask: Decimal
    event_time: Optional[datetime]
    local_receive_time: datetime
    event_time_transaction: Optional[datetime] = None


@dataclass
class Spread:
    symbol: str
    exchange_a: str
    exchange_b: str
    bid_a: Decimal
    ask_a: Decimal
    bid_b: Decimal
    ask_b: Decimal
    spread_bps: float
    mid_price_a: Decimal
    mid_price_b: Decimal
    timestamp: datetime


@dataclass
class ExchangeSnapshot:
    exchange: str
    symbol: str
    best_bid: Decimal
    best_ask: Decimal
    event_time: Optional[datetime]
    local_time: datetime
    latency_ingest_ms: Optional[float] = None


@dataclass
class SpreadSnapshot:
    symbol: str
    direction: str
    spread_abs: float
    spread_pct: float
    bps: float
    mid_ref: float
    bid_binance: Decimal
    ask_binance: Decimal
    mid_binance: float
    bid_bybit: Decimal
    ask_bybit: Decimal
    mid_bybit: float
    timestamp: datetime
