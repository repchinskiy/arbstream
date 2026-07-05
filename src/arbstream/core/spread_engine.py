from __future__ import annotations

import logging
import math
from datetime import datetime, timezone
from decimal import Decimal
from typing import Optional

from arbstream.core.models import Quote, Spread, SpreadSnapshot

logger = logging.getLogger(__name__)


def _price_valid(value: object) -> bool:
    """Return True when *value* is a finite positive number (int, float, Decimal)."""
    if value is None:
        return False
    try:
        f = float(value)
    except (ValueError, TypeError, OverflowError):
        return False
    return math.isfinite(f) and f > 0


class SpreadEngine:
    """Core business logic for cross-exchange spread computation.

    Maintains the latest ``Quote`` per (exchange, symbol) pair.
    When both sides of a symbol are available (e.g. binance + bybit),
    it computes the directional cross-exchange spread.

    Direction semantics:
        A→B means BUY on A (pay ask), SELL on B (hit bid).
        The ``best`` direction is the one with the larger (less negative)
        spread value.

    This module contains **no trading logic** — it only computes and
    exposes spreads.  Negative spreads are preserved (not clamped)
    so that the trend can be observed over time.
    """

    def __init__(self) -> None:
        self._quotes: dict[tuple[str, str], Quote] = {}
        self._recent_spreads: list[Spread] = []
        self._max_spreads = 1000

    def update_quote(self, quote: Quote) -> None:
        """Process an incoming quote.

        Stores the quote and computes spreads for any symbol where both
        exchange sides are known.

        Parameters
        ----------
        quote : Quote
            Normalised market-data quote.
        """
        key = (quote.exchange, quote.symbol)
        self._quotes[key] = quote

        for other_exchange in self._other_exchanges(quote.exchange):
            other_key = (other_exchange, quote.symbol)
            other = self._quotes.get(other_key)
            if other is None:
                continue
            spread = self._compute_spread(quote, other)
            if spread is not None:
                self._recent_spreads.append(spread)
                if len(self._recent_spreads) > self._max_spreads:
                    self._recent_spreads.pop(0)

    def _other_exchanges(self, exclude: str) -> list[str]:
        known = {e for e, _ in self._quotes}
        return [e for e in known if e != exclude]

    def recent_spreads(self, limit: int = 10) -> list[Spread]:
        return self._recent_spreads[-limit:]

    def latest_quotes(self) -> dict[tuple[str, str], Quote]:
        return dict(self._quotes)

    def spread_snapshots(self) -> list[SpreadSnapshot]:
        """Compute a directional snapshot for every symbol with ≥2 exchanges.

        Returns
        -------
        list[SpreadSnapshot]
            One entry per symbol that has quotes from at least two exchanges.
        """
        by_symbol: dict[str, dict[str, Quote]] = {}
        for (exchange, symbol), quote in self._quotes.items():
            by_symbol.setdefault(symbol, {})[exchange] = quote

        snapshots: list[SpreadSnapshot] = []
        for symbol, exchange_quotes in by_symbol.items():
            exchs = list(exchange_quotes.keys())
            if len(exchs) < 2:
                logger.debug(
                    "spread_snapshots: skipping %s — only %d exchange(s) have data (%s)",
                    symbol, len(exchs), ", ".join(sorted(exchs)),
                )
                continue

            snap = self._compute_directional(
                exchange_quotes["binance"],
                exchange_quotes["bybit"],
                symbol,
            )
            if snap is None:
                logger.debug(
                    "spread_snapshots: %s skipped — _compute_directional "
                    "returned None (invalid prices or mid_ref)",
                    symbol,
                )
                continue
            snapshots.append(snap)
        return snapshots

    @staticmethod
    def _compute_directional(
        binance: Quote, bybit: Quote, symbol: str,
    ) -> SpreadSnapshot | None:
        """Compute directional spreads between a binance and bybit quote.

        Returns ``None`` when any price is invalid (None, NaN, ≤ 0) or
        no valid mid reference can be derived.
        """
        if not all(
            _price_valid(p)
            for p in (binance.bid, binance.ask, bybit.bid, bybit.ask)
        ):
            logger.debug(
                "spread_snapshots: %s skipped — invalid prices",
                symbol,
            )
            return None

        bin_bid = float(binance.bid)
        bin_ask = float(binance.ask)
        byb_bid = float(bybit.bid)
        byb_ask = float(bybit.ask)

        spread_bybit_to_binance = bin_bid - byb_ask
        spread_binance_to_bybit = byb_bid - bin_ask

        if spread_bybit_to_binance >= spread_binance_to_bybit:
            best_spread = spread_bybit_to_binance
            direction = "BYBIT→BINANCE"
        else:
            best_spread = spread_binance_to_bybit
            direction = "BINANCE→BYBIT"

        mid_binance = (bin_bid + bin_ask) / 2.0
        mid_bybit = (byb_bid + byb_ask) / 2.0

        valid_mids = [m for m in (mid_binance, mid_bybit) if m > 0]
        if not valid_mids:
            logger.debug(
                "spread_snapshots: %s skipped — no valid mid prices available",
                symbol,
            )
            return None

        mid_ref = sum(valid_mids) / len(valid_mids)

        spread_pct = (best_spread / mid_ref) * 100.0 if mid_ref > 0 else 0.0
        bps = spread_pct * 100.0

        return SpreadSnapshot(
            symbol=symbol,
            direction=direction,
            spread_abs=best_spread,
            spread_pct=spread_pct,
            bps=bps,
            mid_ref=mid_ref,
            bid_binance=binance.bid,
            ask_binance=binance.ask,
            mid_binance=mid_binance,
            bid_bybit=bybit.bid,
            ask_bybit=bybit.ask,
            mid_bybit=mid_bybit,
            timestamp=datetime.now(timezone.utc),
        )

    @staticmethod
    def _compute_spread(a: Quote, b: Quote) -> Optional[Spread]:
        if a.bid <= 0 or a.ask <= 0 or b.bid <= 0 or b.ask <= 0:
            return None
        mid_a = (a.bid + a.ask) / Decimal("2")
        mid_b = (b.bid + b.ask) / Decimal("2")
        if mid_a == Decimal("0") or mid_b == Decimal("0"):
            return None
        diff = abs(mid_a - mid_b)
        avg_mid = (mid_a + mid_b) / Decimal("2")
        spread_bps = float(diff / avg_mid) * 10_000
        return Spread(
            symbol=a.symbol,
            exchange_a=a.exchange,
            exchange_b=b.exchange,
            bid_a=a.bid,
            ask_a=a.ask,
            bid_b=b.bid,
            ask_b=b.ask,
            spread_bps=spread_bps,
            mid_price_a=mid_a,
            mid_price_b=mid_b,
            timestamp=datetime.now(timezone.utc),
        )
