from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime, timezone
from pathlib import Path

from arbstream.config.settings import ArbstreamSettings
from arbstream.core.exchanges import ExchangeAdapter, get_adapter
from arbstream.core.latency import LatencySample, LatencyTracker
from arbstream.core.spread_engine import SpreadEngine
from arbstream.core.ws_client import StandardWsClient
from arbstream.runner.ping_probe import run_ping_probe
from arbstream.ui.console_view import render_snapshot
from arbstream.web.server import broadcaster, app as web_app

logger = logging.getLogger("arbstream")


def _host_from_url(url: str) -> str:
    """Extract hostname from a WebSocket URL, stripping port if present.

    >>> _host_from_url("wss://fstream.binance.com/ws")
    'fstream.binance.com'
    >>> _host_from_url("wss://stream.bybit.com:443/v5/public/linear")
    'stream.bybit.com'
    """
    from urllib.parse import urlparse
    return urlparse(url).hostname or url


def _build_ws_clients(
    settings: ArbstreamSettings,
) -> list[tuple[StandardWsClient, ExchangeAdapter]]:
    pairs: list[tuple[StandardWsClient, ExchangeAdapter]] = []
    for ex in settings.exchanges:
        if not ex.enabled:
            continue
        adapter = get_adapter(ex.name)
        subs = [adapter.subscription_message(s.symbol) for s in settings.symbols]
        client = StandardWsClient(
            ex.ws_url,
            name=ex.name,
            subscriptions=subs,
        )
        pairs.append((client, adapter))
    return pairs


async def _log_stats_periodically(
    tracker: LatencyTracker,
    engine: SpreadEngine,
    window_size: int,
    interval: float = 3.0,
) -> None:
    while True:
        await asyncio.sleep(interval)
        try:
            snap = tracker.snapshot()
            spreads = engine.spread_snapshots()
            render_snapshot(snap, spreads, window_size=window_size)
            broadcaster.publish(snap, spreads, window_size=window_size)
        except Exception:
            logger.exception("stats rendering failed — continuing")


async def amain(settings: ArbstreamSettings) -> None:
    tracker = LatencyTracker(window_size=settings.latency_window_size)
    engine = SpreadEngine()
    ws_pairs = _build_ws_clients(settings)

    ws_tasks = []
    for client, adapter in ws_pairs:
        async def handler(raw: str, _adapter=adapter) -> None:
            receive_time = datetime.now(timezone.utc)

            try:
                parsed_dict = json.loads(raw)
            except json.JSONDecodeError:
                return
            after_parse_time = datetime.now(timezone.utc)

            quote = _adapter.parse_ticker(parsed_dict)
            if quote is None:
                return
            quote.local_receive_time = receive_time

            engine.update_quote(quote)
            after_logic_time = datetime.now(timezone.utc)

            sample = LatencySample(
                event_time_exchange=quote.event_time,
                exchange=quote.exchange,
                event_time_exchange_transaction=quote.event_time_transaction,
                receive_time=receive_time,
                after_parse_time=after_parse_time,
                after_logic_time=after_logic_time,
            )
            tracker.record_sample(sample)

        ws_tasks.append(asyncio.create_task(client.connect_and_listen(handler)))

    log_task = asyncio.create_task(
        _log_stats_periodically(
            tracker, engine, window_size=settings.latency_window_size, interval=3.0
        )
    )

    ping_task: asyncio.Task | None = None
    if settings.ping.enabled:
        ping_hosts = sorted(
            (ex.name, f"{_host_from_url(ex.ws_url)}:443")
            for ex in settings.exchanges
            if ex.enabled
        )
        ping_task = asyncio.create_task(
            run_ping_probe(
                latency_tracker=tracker,
                hosts=ping_hosts,
                interval_seconds=settings.ping.interval_seconds,
            )
        )

    logger.info("arbstream started — press Ctrl+C to stop")

    web_task: asyncio.Task | None = None
    if settings.api.enabled:
        import uvicorn
        cfg = uvicorn.Config(web_app, host=settings.api.host, port=settings.api.port, log_level="warning")
        server = uvicorn.Server(cfg)
        web_task = asyncio.create_task(server.serve())

    try:
        tasks = [t for t in [*ws_tasks, log_task, ping_task, web_task] if t is not None]
        await asyncio.gather(*tasks)
    except asyncio.CancelledError:
        pass
    finally:
        logger.info("arbstream shut down")


def main() -> None:
    import argparse

    parser = argparse.ArgumentParser(
        description="arbstream — crypto arbitrage latency monitor"
    )
    parser.add_argument(
        "-c", "--config",
        default="arbstream_config.yaml",
        help="Path to YAML configuration file",
    )
    args = parser.parse_args()

    config_path = Path(args.config)
    settings = ArbstreamSettings.from_yaml(config_path)

    logging.basicConfig(
        level=logging.INFO,
        # level=logging.DEBUG,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    try:
        asyncio.run(amain(settings))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
