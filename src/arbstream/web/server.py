from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from pathlib import Path

import httpx
import markdown
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, StreamingResponse

from arbstream.core.latency import LatencyMetricsSnapshot, LatencyStats
from arbstream.core.models import SpreadSnapshot

app = FastAPI(title="arbstream")

_server_location: str = "..."

@app.on_event("startup")
async def _fetch_location():
    global _server_location
    try:
        async with httpx.AsyncClient(timeout=5) as c:
            r = await c.get("http://ip-api.com/json/")
            data = r.json()
            if data.get("status") == "success":
                parts = [data.get("city", ""), data.get("regionName", ""), data.get("country", "")]
                loc = ", ".join(p for p in parts if p)
                org = data.get("org", "") or data.get("isp", "")
                if org:
                    loc += f" ({org})"
                _server_location = loc
            else:
                _server_location = data.get("message", "unknown")
    except Exception:
        _server_location = "unknown"


@dataclass
class SnapshotBroadcaster:
    _subscribers: list[asyncio.Event] = field(default_factory=list)
    _latest: str = ""

    def publish(self, latency: LatencyMetricsSnapshot, spreads: list[SpreadSnapshot], window_size: int = 500) -> None:
        self._latest = self._serialize(latency, spreads, window_size)
        for ev in self._subscribers:
            ev.set()

    def latest(self) -> str:
        return self._latest

    async def subscribe(self):
        event = asyncio.Event()
        self._subscribers.append(event)
        try:
            while True:
                await event.wait()
                event.clear()
                yield f"data: {self._latest}\n\n"
        finally:
            self._subscribers.remove(event)

    @staticmethod
    def _serialize(latency: LatencyMetricsSnapshot, spreads: list[SpreadSnapshot], window_size: int) -> str:
        def ls(s: LatencyStats) -> dict[str, float]:
            return {"avg": s.avg_ms, "min": s.min_ms, "max": s.max_ms}

        def ss(s: SpreadSnapshot) -> dict[str, Any]:
            if "BINANCE\u2192" in s.direction:
                buy = float(s.ask_binance)
                sell = float(s.bid_bybit)
            else:
                buy = float(s.ask_bybit)
                sell = float(s.bid_binance)
            return {
                "symbol": s.symbol,
                "direction": s.direction,
                "buy": buy,
                "sell": sell,
                "spread_abs": s.spread_abs,
                "spread_pct": s.spread_pct,
                "bps": s.bps,
                "positive": s.spread_abs > 0,
            }

        payload = {
            "ts": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
            "window": window_size,
            "msg_s": round(latency.messages_per_second),
            "e2e": ls(latency.event_to_decision),
            "e2e_bi": ls(latency.event_to_decision_binance),
            "e2e_by": ls(latency.event_to_decision_bybit),
            "ingest": ls(latency.ingest),
            "parse": ls(latency.parse),
            "logic": ls(latency.logic),
            "ping_rtt": {"avg": latency.ping_rtt.avg_ms},
            "ping_bi": ls(latency.ping_rtt_binance),
            "ping_by": ls(latency.ping_rtt_bybit),
            "spreads": [ss(s) for s in spreads],
        }
        return json.dumps(payload)


broadcaster = SnapshotBroadcaster()


@app.get("/", response_class=HTMLResponse)
async def index():
    return HTMLResponse(_HTML.replace("__LOCATION__", _server_location))


@app.get("/events")
async def events(request: Request):
    return StreamingResponse(
        broadcaster.subscribe(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@app.get("/console", response_class=HTMLResponse)
async def console():
    return HTMLResponse(_CONSOLE_HTML)


_HERE = Path(__file__).resolve().parent.parent.parent.parent
_md = markdown.Markdown(extensions=["tables", "fenced_code"])


def _render_md(path: str) -> str:
    html = _md.convert(Path(path).read_text(encoding="utf-8"))
    return f"""\
<!DOCTYPE html>
<html lang="uk">
<head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1.0">
<title>{Path(path).stem}</title>
<style>
  * {{ margin: 0; padding: 0; box-sizing: border-box; }}
  body {{ background: #0d1117; color: #c9d1d9; font-family: 'SFMono-Regular', Consolas, 'Liberation Mono', Menlo, monospace; font-size: 14px; padding: 24px; max-width: 900px; margin: 0 auto; line-height: 1.6; }}
  h1 {{ color: #58a6ff; font-size: 20px; margin: 20px 0 12px 0; }}
  h2 {{ color: #58a6ff; font-size: 16px; margin: 18px 0 8px 0; }}
  h3 {{ color: #c9d1d9; font-size: 14px; margin: 14px 0 6px 0; }}
  a {{ color: #58a6ff; }}
  code {{ background: #161b22; padding: 1px 5px; border-radius: 3px; font-size: 13px; }}
  pre {{ background: #161b22; padding: 12px; border-radius: 6px; overflow-x: auto; margin: 8px 0; }}
  table {{ border-collapse: collapse; margin: 8px 0; }}
  th, td {{ text-align: left; padding: 4px 10px; border: 1px solid #30363d; }}
  th {{ color: #8b949e; font-size: 12px; text-transform: uppercase; }}
  ul, ol {{ padding-left: 20px; margin: 6px 0; }}
  li {{ margin-bottom: 2px; }}
  p {{ margin: 6px 0; }}
  hr {{ border: none; border-top: 1px solid #30363d; margin: 16px 0; }}
  .back {{ margin-bottom: 12px; }}
</style>
</head>
<body>
<div class="back"><a href="/">&larr; Dashboard</a></div>
{html}
</body>
</html>"""


@app.get("/readme")
async def readme():
    return HTMLResponse(_render_md(str(_HERE / "README.md")))


@app.get("/metrics")
async def metrics():
    return HTMLResponse(_render_md(str(_HERE / "metrics.md")))


_CONSOLE_HTML = """\
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1.0">
<title>arbstream console</title>
<style>
  * { margin: 0; padding: 0; box-sizing: border-box; }
  body { background: #0a0a0a; font-family: 'SFMono-Regular', Consolas, 'Liberation Mono', Menlo, monospace; font-size: 13px; padding: 16px; }
  .window {
    background: #0d0d0d; border: 1px solid #222; border-radius: 8px; overflow: hidden;
    max-width: 1100px; margin: 0 auto; box-shadow: 0 4px 24px rgba(0,0,0,0.6);
  }
  .titlebar {
    background: #151515; padding: 8px 14px; border-bottom: 1px solid #222;
    display: flex; align-items: center; gap: 8px; user-select: none;
  }
  .dot { width: 10px; height: 10px; border-radius: 50%; display: inline-block; }
  .dot.r { background: #ff5f56; }
  .dot.y { background: #ffbd2e; }
  .dot.g { background: #27c93f; }
  .title { color: #555; font-size: 12px; margin-left: 8px; }
  .body { padding: 16px; color: #bbb; line-height: 1.5; }
  .body > div { white-space: pre; font-family: inherit; }
  .dim { color: #666; }
  .cyan { color: #58a6ff; }
  .yellow { color: #d29922; }
  .green { color: #3fb950; }
  .blue { color: #58a6ff; }
  .red { color: #f85149; }
  .spread-line { line-height: 1.5; }
  .spread-line .header { color: #555; }
  .sep { height: 1px; background: #222; margin: 10px 0; }
</style>
</head>
<body>
<div class="window">
<div class="titlebar">
  <span class="dot r"></span><span class="dot y"></span><span class="dot g"></span>
  <span class="title">arbstream — console</span>
</div>
<div class="body" id="out"></div>
</div>
<script>
const ev = new EventSource('/events');
ev.onmessage = e => {
  const d = JSON.parse(e.data);
  const f1 = v => v.toFixed(1);
  const f2 = v => v.toFixed(2);
  const f3 = v => v.toFixed(3);
  const lines = [];

  // timestamp
  lines.push('<div class="dim">' + d.ts + ' UTC</div>');

  // latency header
  lines.push('<div>-- <span class="cyan">Latency[window=' + d.window + ']</span> -- msg/s=' + d.msg_s + '</div>');
  lines.push('<div></div>');

  // e2e line
  let s = '<span class="yellow">e2e(avg/min/max)=' + f1(d.e2e.avg) + '/' + f1(d.e2e.min) + '/' + f1(d.e2e.max) + ' ms</span>';
  s += '  <span class="green">e2e_bi=' + f1(d.e2e_bi.avg) + '/' + f1(d.e2e_bi.min) + '/' + f1(d.e2e_bi.max) + ' ms</span>';
  s += '  <span class="blue">e2e_by=' + f1(d.e2e_by.avg) + '/' + f1(d.e2e_by.min) + '/' + f1(d.e2e_by.max) + ' ms</span>';
  lines.push('<div>' + s + '</div>');

  // processing line
  s = 'ingest(avg/min/max)=' + f1(d.ingest.avg) + '/' + f1(d.ingest.min) + '/' + f1(d.ingest.max) + ' ms';
  s += '  parse(avg/min/max)=' + f2(d.parse.avg) + '/' + f2(d.parse.min) + '/' + f2(d.parse.max) + ' ms';
  s += '  logic(avg/min/max)=' + f3(d.logic.avg) + '/' + f3(d.logic.min) + '/' + f3(d.logic.max) + ' ms';
  lines.push('<div>' + s + '</div>');

  // ping line
  s = 'ping_rtt(avg)=' + f1(d.ping_rtt.avg) + ' ms';
  s += '  ping_bi=' + f1(d.ping_bi.avg) + '/' + f1(d.ping_bi.min) + '/' + f1(d.ping_bi.max) + ' ms';
  s += '  ping_by=' + f1(d.ping_by.avg) + '/' + f1(d.ping_by.min) + '/' + f1(d.ping_by.max) + ' ms';
  lines.push('<div>' + s + '</div>');

  lines.push('<div></div>');

  // spread header
  lines.push('<div class="spread-line"><span class="header">Symbol      Direction         Buy      Sell     Spread (USDT)   Spread %       Bps</span></div>');

  // spread rows
  for (const s of d.spreads) {
    const cl = s.spread_abs > 0 ? 'green' : s.spread_abs < 0 ? 'red' : 'dim';
    const sign = s.spread_abs > 0 ? '+' : '';
    const buy = s.buy.toFixed(2);
    const sell = s.sell.toFixed(2);
    const spd = sign + s.spread_abs.toFixed(2);
    const pct = sign + s.spread_pct.toFixed(4) + '%';
    const bps = sign + s.bps.toFixed(2);
    const row = s.symbol.padEnd(13) + s.direction.padEnd(16) + buy.padStart(9) + sell.padStart(9) + spd.padStart(14) + pct.padStart(13) + bps.padStart(11);
    lines.push('<div class="spread-line ' + cl + '">' + row + '</div>');
  }

  document.getElementById('out').innerHTML = lines.join('\\n');
};
</script>
</body>
</html>"""


_HTML = """\

<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1.0">
<title>arbstream</title>
<style>
  * { margin: 0; padding: 0; box-sizing: border-box; }
  body { background: #0d1117; color: #c9d1d9; font-family: 'SFMono-Regular', Consolas, 'Liberation Mono', Menlo, monospace; font-size: 14px; padding: 20px; }
  .header { display: flex; gap: 24px; align-items: baseline; flex-wrap: wrap; margin-bottom: 16px; }
  .header h1 { color: #58a6ff; font-size: 16px; font-weight: 600; }
  .header .ts { color: #8b949e; font-size: 13px; }
  .header .loc { color: #484f58; font-size: 12px; }
  .header .msg { color: #58a6ff; font-size: 14px; }
  .header .powered { margin-left: auto; color: #8b949e; font-size: 13px; font-weight: 700; letter-spacing: 0.3px; }
  .powered-link { text-decoration: none; }
  .powered-link:hover .powered { color: #58a6ff; }
  .metrics { display: grid; gap: 12px; margin-bottom: 20px; }
  .row { display: flex; gap: 24px; flex-wrap: wrap; }
  .card { display: flex; gap: 16px; flex-wrap: wrap; }
  .metric { background: #161b22; border: 1px solid #30363d; border-radius: 6px; padding: 8px 14px; white-space: nowrap; }
  .metric .label { color: #8b949e; font-size: 12px; }
  .metric .val  { font-size: 14px; font-weight: 500; }
  .yellow { color: #d29922; }
  .green  { color: #3fb950; }
  .blue   { color: #58a6ff; }
  .red    { color: #f85149; }
  .dim    { color: #484f58; }
  .num    { text-align: right; }
  table { width: 100%; border-collapse: collapse; }
  th { text-align: left; padding: 6px 12px; border-bottom: 1px solid #30363d; color: #8b949e; font-size: 12px; text-transform: uppercase; letter-spacing: 0.5px; }
  th.num { text-align: right; }
  td { padding: 6px 12px; border-bottom: 1px solid #21262d; font-size: 13px; }
  td.num { text-align: right; }
  .sym { color: #58a6ff; }
  .dir { color: #c9d1d9; }
  .about { margin-top: 24px; background: #161b22; border: 1px solid #30363d; border-radius: 6px; }
  .about summary { cursor: pointer; padding: 10px 14px; color: #8b949e; font-size: 13px; font-weight: 500; }
  .about summary:hover { color: #c9d1d9; }
  .about-body { padding: 4px 14px 14px 14px; color: #8b949e; font-size: 13px; line-height: 1.6; }
  .about-body h3 { color: #c9d1d9; font-size: 13px; margin: 10px 0 4px 0; font-weight: 500; }
  .about-body li { margin-bottom: 2px; }
  .about-body .hl { color: #58a6ff; }
  .about-body .hi { color: #d29922; }
  .about-body .hg { color: #3fb950; }
  .about-content { display: flex; gap: 20px; flex-wrap: wrap; }
  .about-text { flex: 1 1 50%; min-width: 260px; }
  .about-console { flex: 1 1 45%; min-width: 320px; }
  .embed-term {
    background: #0d0d0d; border: 1px solid #222; border-radius: 6px;
    font-size: 11px; line-height: 1.4; overflow: hidden;
  }
  .embed-term .titlebar {
    background: #151515; padding: 5px 10px; border-bottom: 1px solid #222;
    display: flex; align-items: center; gap: 6px; user-select: none;
  }
  .embed-term .dot { width: 8px; height: 8px; border-radius: 50%; display: inline-block; }
  .embed-term .dot.r { background: #ff5f56; }
  .embed-term .dot.y { background: #ffbd2e; }
  .embed-term .dot.g { background: #27c93f; }
  .embed-term .title { color: #555; font-size: 10px; margin-left: 4px; }
  .embed-term .body { padding: 10px; color: #bbb; }
  .embed-term .body > div { white-space: pre; font-family: inherit; }
</style>
</head>
<body>
<div class="header">
  <h1>-- Latency --</h1>
  <span class="ts" id="ts"></span>
  <span class="loc" id="loc">__LOCATION__</span>
  <span class="msg" id="msg_s"></span>
  <a href="https://github.com/repchinskiy" target="_blank" class="powered-link"><span class="powered">powered by repchinskiy</span></a>
</div>

<div class="metrics" id="metrics"></div>

<table id="spreads">
  <thead>
    <tr>
      <th>Symbol</th>
      <th>Direction</th>
      <th class="num">Buy</th>
      <th class="num">Sell</th>
      <th class="num">Spread (USDT)</th>
      <th class="num">Spread %</th>
      <th class="num">Bps</th>
    </tr>
  </thead>
  <tbody id="spreads-body"></tbody>
</table>

<details class="about" open>
<summary>Про проект</summary>
<div class="about-body">
<div class="about-content">
<div class="about-text">
<p>
  <b>arbstream</b> — моніторинг крос-біржових спредів та затримок між Binance Futures та Bybit.
</p>

<h3>Метрики затримок (latency)</h3>
<ul>
  <li><span class="hl">msg/s</span> — кількість повідомлень від бірж за секунду (поточний throughput).</li>
  <li><span class="hl">e2e(avg/min/max)</span> — загальний час від появи події на біржі до завершення логіки в нашому процесі (end-to-end). <span class="hi">Жовтий</span></li>
  <li><span class="hl">e2e_bi</span> — те саме, тільки для повідомлень Binance. <span class="hg">Зелений</span></li>
  <li><span class="hl">e2e_by</span> — те саме, тільки для повідомлень Bybit. <span class="hl">Синій</span></li>
  <li><span class="hl">ingest</span> — мережева затримка (від біржі до отримання на нашому сервері).</li>
  <li><span class="hl">parse</span> — час десеріалізації JSON.</li>
  <li><span class="hl">logic</span> — час обчислення спредів.</li>
  <li><span class="hl">ping_rtt</span> — TCP + TLS RTT до бірж.</li>
  <li><span class="hl">ping_bi</span> / <span class="hl">ping_by</span> — RTT окремо для Binance та Bybit.</li>
</ul>

<h3>Таблиця спредів</h3>
<ul>
  <li><span class="hl">Buy</span> — ціна, за якою купуємо на першій біржі (ask).</li>
  <li><span class="hl">Sell</span> — ціна, за якою продаємо на другій біржі (bid).</li>
  <li><span class="hl">Spread (USDT)</span> — різниця між ціною продажу та купівлі в USDT.</li>
  <li><span class="hl">Spread %</span> — відносний спред у відсотках.</li>
  <li><span class="hl">Bps</span> — спред у базисних пунктах (1 bps = 0.01%).</li>
</ul>
<p>
  <span class="hg">Зелений</span> — позитивний спред (профітабельний напрямок).<br>
  <span class="hi">Жовтий</span> — основний e2e (загальна картина).<br>
  <span class="hl">Синій</span> — метрики Bybit.
</p>
</div>
<div class="about-console">
<div class="embed-term">
  <div class="titlebar">
    <span class="dot r"></span><span class="dot y"></span><span class="dot g"></span>
    <span class="title">terminal</span>
  </div>
  <div class="body" id="embed-term-out"></div>
</div>
</div>
</div>
<p style="margin-top: 10px;">
  <a href="/readme" target="_blank" style="color: #58a6ff;">README</a>
  &nbsp;·&nbsp;
  <a href="/metrics" target="_blank" style="color: #58a6ff;">Metrics</a>
  &nbsp;·&nbsp;
  <a href="/console" target="_blank" style="color: #3fb950;">Console</a>
  &nbsp;·&nbsp;
  <a href="/events" target="_blank" style="color: #8b949e;">/events SSE</a>
</p>
</div>
</details>

<script>
const ev = new EventSource('/events');
ev.onmessage = e => {
  const d = JSON.parse(e.data);
  document.getElementById('ts').textContent = d.ts + ' UTC';
  document.getElementById('msg_s').textContent = 'msg/s=' + d.msg_s;

  const rows = [
    { label: 'e2e', val: d.e2e, cls: 'yellow' },
    { label: 'e2e_bi', val: d.e2e_bi, cls: 'green' },
    { label: 'e2e_by', val: d.e2e_by, cls: 'blue' },
    { label: 'ingest', val: d.ingest, cls: '' },
    { label: 'parse', val: d.parse, cls: '', d: 2 },
    { label: 'logic', val: d.logic, cls: '', d: 2 },
    { label: 'ping_rtt', val: d.ping_rtt, cls: '' },
    { label: 'ping_bi', val: d.ping_bi, cls: 'green' },
    { label: 'ping_by', val: d.ping_by, cls: 'blue' },
  ];

  let html = '<div class="row">';
  for (const r of rows) {
    const dec = r.d || 1;
    if (r.val.min !== undefined) {
      html += `<div class="metric"><div class="label ${r.cls}">${r.label}(avg/min/max)</div><div class="val ${r.cls}">${r.val.avg.toFixed(dec)}/${r.val.min.toFixed(dec)}/${r.val.max.toFixed(dec)} ms</div></div>`;
    } else {
      html += `<div class="metric"><div class="label">${r.label}(avg)</div><div class="val">${r.val.avg.toFixed(dec)} ms</div></div>`;
    }
  }
  document.getElementById('metrics').innerHTML = html + '</div>';

  let tbody = '';
  const style = v => v > 0 ? 'green' : v < 0 ? 'red' : 'dim';
  for (const s of d.spreads) {
    const cl = style(s.spread_abs);
    tbody += `<tr><td class="sym">${s.symbol}</td><td class="dir">${s.direction}</td><td class="num ${cl}">${s.buy.toFixed(2)}</td><td class="num ${cl}">${s.sell.toFixed(2)}</td><td class="num ${cl}">${s.spread_abs > 0 ? '+' : ''}${s.spread_abs.toFixed(2)}</td><td class="num ${cl}">${s.spread_pct > 0 ? '+' : ''}${s.spread_pct.toFixed(4)}%</td><td class="num ${cl}">${s.bps > 0 ? '+' : ''}${s.bps.toFixed(2)}</td></tr>`;
  }
  document.getElementById('spreads-body').innerHTML = tbody;

  // embedded terminal
  const termOut = document.getElementById('embed-term-out');
  if (termOut) {
    const f1 = v => v.toFixed(1);
    const f2 = v => v.toFixed(2);
    const f3 = v => v.toFixed(3);
    const t = [];
    t.push('<div class="dim">' + d.ts + ' UTC</div>');
    t.push('<div>-- <span class="cyan">Latency[window=' + d.window + ']</span> -- msg/s=' + d.msg_s + '</div>');
    t.push('<div></div>');
    let s = '<span class="yellow">e2e(avg/min/max)=' + f1(d.e2e.avg) + '/' + f1(d.e2e.min) + '/' + f1(d.e2e.max) + ' ms</span>';
    s += '  <span class="green">e2e_bi=' + f1(d.e2e_bi.avg) + '/' + f1(d.e2e_bi.min) + '/' + f1(d.e2e_bi.max) + ' ms</span>';
    s += '  <span class="blue">e2e_by=' + f1(d.e2e_by.avg) + '/' + f1(d.e2e_by.min) + '/' + f1(d.e2e_by.max) + ' ms</span>';
    t.push('<div>' + s + '</div>');
    s = 'ingest(avg/min/max)=' + f1(d.ingest.avg) + '/' + f1(d.ingest.min) + '/' + f1(d.ingest.max) + ' ms';
    s += '  parse(avg/min/max)=' + f2(d.parse.avg) + '/' + f2(d.parse.min) + '/' + f2(d.parse.max) + ' ms';
    s += '  logic(avg/min/max)=' + f3(d.logic.avg) + '/' + f3(d.logic.min) + '/' + f3(d.logic.max) + ' ms';
    t.push('<div>' + s + '</div>');
    s = 'ping_rtt(avg)=' + f1(d.ping_rtt.avg) + ' ms';
    s += '  ping_bi=' + f1(d.ping_bi.avg) + '/' + f1(d.ping_bi.min) + '/' + f1(d.ping_bi.max) + ' ms';
    s += '  ping_by=' + f1(d.ping_by.avg) + '/' + f1(d.ping_by.min) + '/' + f1(d.ping_by.max) + ' ms';
    t.push('<div>' + s + '</div>');
    t.push('<div></div>');
    t.push('<div class="dim">Symbol      Direction         Buy      Sell     Spread (USDT)   Spread %       Bps</div>');
    for (const sp of d.spreads) {
      const cl = sp.spread_abs > 0 ? 'green' : sp.spread_abs < 0 ? 'red' : 'dim';
      const sign = sp.spread_abs > 0 ? '+' : '';
      const row = sp.symbol.padEnd(13) + sp.direction.padEnd(16) + sp.buy.toFixed(2).padStart(9) + sp.sell.toFixed(2).padStart(9) + (sign + sp.spread_abs.toFixed(2)).padStart(14) + (sign + sp.spread_pct.toFixed(4) + '%').padStart(13) + (sign + sp.bps.toFixed(2)).padStart(11);
      t.push('<div class="' + cl + '">' + row + '</div>');
    }
    termOut.innerHTML = t.join('\\n');
  }
};
</script>
</body>
</html>"""
