from __future__ import annotations

import json
from abc import ABC, abstractmethod
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

from arbstream.core.models import Quote


class ExchangeAdapter(ABC):
    name: str

    @abstractmethod
    def parse_ticker(self, raw: dict[str, Any]) -> Quote | None:
        ...

    @abstractmethod
    def subscription_message(self, symbol: str) -> str:
        ...


class BinanceFuturesAdapter(ExchangeAdapter):
    name = "binance"

    def subscription_message(self, symbol: str) -> str:
        return json.dumps({
            "method": "SUBSCRIBE",
            "params": [f"{symbol.lower()}@bookTicker"],
            "id": 1,
        })

    def parse_ticker(self, raw: dict[str, Any]) -> Quote | None:
        if "data" in raw:
            raw = raw["data"]
        event_time: datetime | None = None
        event_time_transaction: datetime | None = None
        if raw.get("E"):
            event_time = datetime.fromtimestamp(raw["E"] / 1000.0, tz=timezone.utc)
        if raw.get("T"):
            event_time_transaction = datetime.fromtimestamp(raw["T"] / 1000.0, tz=timezone.utc)
        bid = Decimal(str(raw.get("b", "0")))
        ask = Decimal(str(raw.get("a", "0")))
        if bid == 0 and ask == 0:
            return None
        symbol = raw.get("s", "").upper()
        return Quote(
            exchange=self.name,
            symbol=symbol,
            bid=bid,
            ask=ask,
            event_time=event_time,
            event_time_transaction=event_time_transaction,
            local_receive_time=datetime.now(timezone.utc),
        )


class BybitLinearAdapter(ExchangeAdapter):
    name = "bybit"

    def subscription_message(self, symbol: str) -> str:
        return json.dumps({
            "op": "subscribe",
            "args": [f"orderbook.1.{symbol}"],
        })

    def parse_ticker(self, raw: dict[str, Any]) -> Quote | None:
        topic = raw.get("topic", "")
        if "orderbook.1." not in topic:
            return None
        data = raw.get("data", {})
        symbol = data.get("s", "")

        bids = data.get("b", [])
        asks = data.get("a", [])
        if not bids or not asks:
            return None
        bid = Decimal(str(bids[0][0]))
        ask = Decimal(str(asks[0][0]))
        if bid == 0 and ask == 0:
            return None

        event_time: datetime | None = None
        ts_val = raw.get("ts")
        if ts_val is not None:
            event_time = datetime.fromtimestamp(ts_val / 1000.0, tz=timezone.utc)

        event_time_transaction: datetime | None = None
        cts = raw.get("cts")
        if cts is not None:
            event_time_transaction = datetime.fromtimestamp(cts / 1000.0, tz=timezone.utc)

        return Quote(
            exchange=self.name,
            symbol=symbol,
            bid=bid,
            ask=ask,
            event_time=event_time,
            event_time_transaction=event_time_transaction,
            local_receive_time=datetime.now(timezone.utc),
        )


def get_adapter(exchange_name: str) -> ExchangeAdapter:
    adapters = {
        "binance": BinanceFuturesAdapter(),
        "bybit": BybitLinearAdapter(),
    }
    adapter = adapters.get(exchange_name)
    if adapter is None:
        raise ValueError(f"Unknown exchange: {exchange_name}")
    return adapter
