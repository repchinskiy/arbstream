from __future__ import annotations

from typing import Optional

from fastapi import FastAPI

from arbstream.api.schemas import LatencySnapshotResponse, LatencyStatsResponse, SpreadResponse
from arbstream.core.latency import LatencyMetricsSnapshot, LatencyStats


def _stats_to_response(s: LatencyStats) -> LatencyStatsResponse:
    return LatencyStatsResponse(
        count=s.count,
        avg_ms=s.avg_ms,
        min_ms=s.min_ms,
        max_ms=s.max_ms,
        p95_ms=s.p95_ms,
        p99_ms=s.p99_ms,
    )


def create_app(
    latency_snapshot_fn=None,
    spreads_fn=None,
) -> FastAPI:
    """Create a FastAPI application exposing arbstream metrics.

    Parameters
    ----------
    latency_snapshot_fn :
        Callable returning ``LatencyMetricsSnapshot``.  If ``None``
        the ``/metrics`` endpoint returns an error.
    spreads_fn :
        Callable returning ``list[Spread]``.  If ``None`` the
        ``/spreads`` endpoint returns an error.
    """
    app = FastAPI(title="arbstream", version="0.1.0")

    @app.get("/health")
    async def health():
        return {"status": "ok"}

    @app.get("/metrics", response_model=LatencySnapshotResponse)
    async def get_metrics():
        if latency_snapshot_fn is None:
            from fastapi.responses import JSONResponse
            return JSONResponse(
                {"error": "latency tracker not available"}, status_code=503
            )
        snap: LatencyMetricsSnapshot = latency_snapshot_fn()
        return LatencySnapshotResponse(
            ingest=_stats_to_response(snap.ingest),
            parse=_stats_to_response(snap.parse),
            logic=_stats_to_response(snap.logic),
            event_to_decision=_stats_to_response(snap.event_to_decision),
            ping_rtt=_stats_to_response(snap.ping_rtt),
            messages_per_second=snap.messages_per_second,
            timestamp=snap.timestamp,
        )

    @app.get("/spreads", response_model=list[SpreadResponse])
    async def get_spreads(limit: int = 10):
        if spreads_fn is None:
            from fastapi.responses import JSONResponse
            return JSONResponse(
                {"error": "spread engine not available"}, status_code=503
            )
        raw = spreads_fn(limit=limit)
        return [
            SpreadResponse(
                symbol=s.symbol,
                exchange_a=s.exchange_a,
                exchange_b=s.exchange_b,
                spread_bps=s.spread_bps,
                mid_price_a=float(s.mid_price_a),
                mid_price_b=float(s.mid_price_b),
                timestamp=s.timestamp,
            )
            for s in raw
        ]

    return app
