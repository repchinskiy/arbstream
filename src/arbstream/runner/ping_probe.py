from __future__ import annotations

import asyncio
import logging
import time

from arbstream.core.latency import LatencyTracker

logger = logging.getLogger("arbstream.ping")


async def run_ping_probe(
    latency_tracker: LatencyTracker,
    hosts: list[tuple[str, str]],  # (exchange_name, host:port)
    interval_seconds: float = 10.0,
) -> None:
    """Measure TCP connect RTT to *hosts* and feed results into *latency_tracker*.

    Runs forever until cancelled.  For each tick it measures RTT to every
    host in sequence (with a 5 s per-host timeout) and records one
    ``record_ping_rtt()`` call per successful measurement.  Network errors
    are silently skipped so the probe never crashes the application.
    """
    parsed: list[tuple[str, str, int]] = []
    for exchange_name, entry in hosts:
        host, _, port_str = entry.partition(":")
        port = int(port_str) if port_str else 443
        parsed.append((exchange_name, host, port))

    while True:
        await asyncio.sleep(interval_seconds)
        for exchange_name, host, port in parsed:
            rtt = await _measure_rtt(host, port)
            if rtt is not None:
                latency_tracker.record_ping_rtt(rtt, exchange=exchange_name)


async def _measure_rtt(host: str, port: int) -> float | None:
    """Return TCP + TLS handshake RTT in milliseconds, or None on failure."""
    try:
        t0 = time.monotonic()
        _, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port, ssl=True),
            timeout=5.0,
        )
        rtt = (time.monotonic() - t0) * 1000.0
        writer.close()
        await writer.wait_closed()
        return rtt
    except Exception:
        logger.debug("ping probe failed for %s:%d", host, port)
        return None
