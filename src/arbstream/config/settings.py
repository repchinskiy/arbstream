from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

import yaml


@dataclass(frozen=True)
class SymbolConfig:
    symbol: str
    binance_symbol: str
    bybit_symbol: str


@dataclass(frozen=True)
class ExchangeConfig:
    name: str
    ws_url: str
    enabled: bool = True


@dataclass(frozen=True)
class WebSocketBackend:
    backend: Literal["standard"] = "standard"


@dataclass(frozen=True)
class UISettings:
    refresh_interval_ms: int = 200


@dataclass(frozen=True)
class APISettings:
    host: str = "0.0.0.0"
    port: int = 8000
    enabled: bool = True


@dataclass(frozen=True)
class PingSettings:
    enabled: bool = True
    interval_seconds: float = 10.0


@dataclass(frozen=True)
class ArbstreamSettings:
    symbols: list[SymbolConfig] = field(default_factory=lambda: _default_symbols())
    exchanges: list[ExchangeConfig] = field(default_factory=lambda: _default_exchanges())
    ws_backend: WebSocketBackend = field(default_factory=WebSocketBackend)
    ui: UISettings = field(default_factory=UISettings)
    api: APISettings = field(default_factory=APISettings)
    ping: PingSettings = field(default_factory=PingSettings)
    latency_window_size: int = 500

    @classmethod
    def from_yaml(cls, path: str | Path) -> ArbstreamSettings:
        path = Path(path)
        if not path.exists():
            return cls()
        with open(path, "r", encoding="utf-8") as f:
            raw = yaml.safe_load(f)
        return cls._from_dict(raw or {})

    @classmethod
    def _from_dict(cls, raw: dict) -> ArbstreamSettings:
        symbols_raw = raw.get("symbols", [])
        symbols = [
            SymbolConfig(
                symbol=s["symbol"],
                binance_symbol=s.get("binance_symbol", s["symbol"]),
                bybit_symbol=s.get("bybit_symbol", s["symbol"]),
            )
            for s in symbols_raw
        ]
        exchanges_raw = raw.get("exchanges", [])
        exchanges = [
            ExchangeConfig(name=e["name"], ws_url=e["ws_url"], enabled=e.get("enabled", True))
            for e in exchanges_raw
        ]
        ws_backend_raw = raw.get("ws_backend", {})
        ws_backend = WebSocketBackend(backend=ws_backend_raw.get("backend", "standard"))
        ui_raw = raw.get("ui", {})
        ui = UISettings(refresh_interval_ms=ui_raw.get("refresh_interval_ms", 200))
        api_raw = raw.get("api", {})
        api = APISettings(
            host=api_raw.get("host", "0.0.0.0"),
            port=api_raw.get("port", 8000),
            enabled=api_raw.get("enabled", True),
        )
        ping_raw = raw.get("ping", {})
        ping = PingSettings(
            enabled=ping_raw.get("enabled", True),
            interval_seconds=ping_raw.get("interval_seconds", 10.0),
        )
        return cls(
            symbols=symbols if symbols else _default_symbols(),
            exchanges=exchanges if exchanges else _default_exchanges(),
            ws_backend=ws_backend,
            ui=ui,
            api=api,
            ping=ping,
            latency_window_size=raw.get("latency_window_size", 10_000),
        )


def _default_symbols() -> list[SymbolConfig]:
    return [
        SymbolConfig(symbol="BTCUSDT", binance_symbol="btcusdt", bybit_symbol="BTCUSDT"),
        SymbolConfig(symbol="ETHUSDT", binance_symbol="ethusdt", bybit_symbol="ETHUSDT"),
        SymbolConfig(symbol="BNBUSDT", binance_symbol="bnbusdt", bybit_symbol="BNBUSDT"),
    ]


def _default_exchanges() -> list[ExchangeConfig]:
    return [
        ExchangeConfig(
            name="binance",
            ws_url="wss://fstream.binance.com/ws",
        ),
        ExchangeConfig(
            name="bybit",
            ws_url="wss://stream.bybit.com/v5/public/linear",
        ),
    ]
