from __future__ import annotations

import io
import sys
from collections.abc import Iterable
from datetime import datetime, timezone

from rich.console import Console
from rich.table import Table

from arbstream.core.latency import LatencyMetricsSnapshot
from arbstream.core.models import SpreadSnapshot

console = Console(
    force_terminal=True,
    file=io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8"),
)


def render_snapshot(
    latency: LatencyMetricsSnapshot,
    spreads: Iterable[SpreadSnapshot],
    window_size: int = 500,
) -> None:
    """Print a colour-coded latency summary and spreads table to the console."""
    now = datetime.now(timezone.utc)
    console.print(f"[dim]{now.strftime('%Y-%m-%d %H:%M:%S')} UTC[/]")
    etd = latency.event_to_decision
    etd_bin = latency.event_to_decision_binance
    etd_byb = latency.event_to_decision_bybit
    ingest = latency.ingest
    parse_s = latency.parse
    logic = latency.logic
    ping = latency.ping_rtt
    ping_bin = latency.ping_rtt_binance
    ping_byb = latency.ping_rtt_bybit

    console.print(
        f"[bold cyan]-- Latency\\[window={window_size}] --[/] "
        f"msg/s={latency.messages_per_second:.0f}"
    )
    console.print(
        f"[yellow]e2e(avg/min/max)={etd.avg_ms:.1f}/{etd.min_ms:.1f}/{etd.max_ms:.1f} ms[/]  "
        f"[green]e2e_bi={etd_bin.avg_ms:.1f}/{etd_bin.min_ms:.1f}/{etd_bin.max_ms:.1f} ms[/]  "
        f"[blue]e2e_by={etd_byb.avg_ms:.1f}/{etd_byb.min_ms:.1f}/{etd_byb.max_ms:.1f} ms[/]"
    )
    console.print(
        f"ingest(avg/min/max)={ingest.avg_ms:.1f}/{ingest.min_ms:.1f}/{ingest.max_ms:.1f} ms  "
        f"parse(avg/min/max)={parse_s.avg_ms:.2f}/{parse_s.min_ms:.2f}/{parse_s.max_ms:.2f} ms  "
        f"logic(avg/min/max)={logic.avg_ms:.3f}/{logic.min_ms:.3f}/{logic.max_ms:.3f} ms"
    )
    console.print(
        f"ping_rtt(avg)={ping.avg_ms:.1f} ms  "
        f"ping_bi={ping_bin.avg_ms:.1f}/{ping_bin.min_ms:.1f}/{ping_bin.max_ms:.1f} ms  "
        f"ping_by={ping_byb.avg_ms:.1f}/{ping_byb.min_ms:.1f}/{ping_byb.max_ms:.1f} ms"
    )

    spread_list = list(spreads)
    if not spread_list:
        return

    table = Table(
        show_header=True,
        header_style="bold magenta",
        box=None,
        padding=(0, 1),
    )
    table.add_column("Symbol", style="cyan")
    table.add_column("Direction", style="white")
    table.add_column("Buy", justify="right")
    table.add_column("Sell", justify="right")
    table.add_column("Spread (USDT)", justify="right")
    table.add_column("Spread %", justify="right")
    table.add_column("Bps", justify="right")

    for s in spread_list:
        if s.spread_abs > 0:
            style = "green"
        elif s.spread_abs < 0:
            style = "red"
        else:
            style = "dim white"

        if "BINANCE→" in s.direction:
            buy_price = s.ask_binance
            sell_price = s.bid_bybit
        else:
            buy_price = s.ask_bybit
            sell_price = s.bid_binance

        def fmt_price(p) -> str:
            return f"[{style}]{p:.2f}[/]"

        table.add_row(
            s.symbol,
            s.direction,
            fmt_price(buy_price),
            fmt_price(sell_price),
            f"[{style}]{s.spread_abs:+.2f}[/]",
            f"[{style}]{s.spread_pct:+.4f}%[/]",
            f"[{style}]{s.bps:+.2f}[/]",
        )

    console.print(table)
