from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel


class LatencyStatsResponse(BaseModel):
    count: int
    avg_ms: float
    min_ms: float
    max_ms: float
    p95_ms: float
    p99_ms: float


class LatencySnapshotResponse(BaseModel):
    ingest: LatencyStatsResponse
    parse: LatencyStatsResponse
    logic: LatencyStatsResponse
    event_to_decision: LatencyStatsResponse
    ping_rtt: LatencyStatsResponse
    messages_per_second: float
    timestamp: datetime


class SpreadResponse(BaseModel):
    symbol: str
    exchange_a: str
    exchange_b: str
    spread_bps: float
    mid_price_a: float
    mid_price_b: float
    timestamp: datetime
