# arbstream

Моніторинг крос-біржових спредів та затримок між Binance Futures та Bybit.

## Огляд

Споживає WebSocket стріми ринкових даних з двох бірж, вимірює затримки end-to-end
від біржових таймстемпів до завершення логіки, обчислює крос-біржові спреди та
відображає метрики через Rich-консоль і FastAPI веб-інтерфейс (SSE, real-time).

### Джерела даних

- **Binance Futures** — `{symbol}@bookTicker` (best bid/ask, real-time, `E` + `T`)
- **Bybit** — `orderbook.1.{symbol}` (top level, 10 ms, snapshot, `ts` + `cts`)

### Що вимірюється

Кожен компонент пайплайну вимірюється окремо:

| Метрика | Від | До |
|---|---|---|
| `ingest` | біржовий `event_time` | отримання в Python |
| `parse` | отримання | десеріалізація JSON |
| `logic` | десеріалізація | завершення логіки спредів |
| `e2e` | біржовий `event_time` | завершення логіки |
| `ping_rtt` | TCP + TLS handshake до біржі |

Всі e2e/tracking метрики доступні як загальні (обидві біржі разом), так і
окремо по кожній біржі (`e2e_bi`, `e2e_by`, `ping_bi`, `ping_by`).

### Не цілі

- Торговельна логіка / виставлення ордерів
- Обхід Cloudflare
- Парсинг глибокого стакану (лише top рівень)

## Швидкий старт

```bash
pip install -r requirements.txt
python -m arbstream.runner.main_async -c arbstream_config.yaml
```

Веб-інтерфейс: `http://localhost:8000`

## Структура проекту

```
arbstream/
├── requirements.txt
├── arbstream_config.yaml          # Конфігурація
├── README.md
├── metrics.md                     # Опис метрик
├── AGENTS.md
└── src/
    └── arbstream/
        ├── config/
        │   └── settings.py        # YAML → ArbstreamSettings
        ├── core/
        │   ├── models.py          # Quote, Spread, SpreadSnapshot
        │   ├── exchanges.py       # BinanceFuturesAdapter, BybitLinearAdapter
        │   ├── latency.py         # LatencyTracker, LatencySample
        │   ├── spread_engine.py   # SpreadEngine
        │   ├── ws_client.py       # BaseWsClient, StandardWsClient
        │   └── parser.py          # JsonParserBase (заглушка на майбутнє)
        ├── ui/
        │   └── console_view.py    # Rich-консоль
        ├── web/
        │   └── server.py          # FastAPI + SSE + HTML
        └── runner/
            ├── main_async.py      # Точка входу
            └── ping_probe.py      # TCP ping / RTT
```

## Конфігурація

Повний список опцій — у `arbstream_config.yaml`. Основне:

```yaml
api:
  host: "0.0.0.0"
  port: 8000
  enabled: true
ping:
  enabled: true
  interval_seconds: 10.0
latency_window_size: 500
```
