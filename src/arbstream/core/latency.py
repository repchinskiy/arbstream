from __future__ import annotations

import math
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Sequence


def _compute_percentile(sorted_values: Sequence[float], percentile: float) -> float:
    """Return the *percentile*th percentile from a sorted sequence.

    Uses linear interpolation between the two nearest ranks (same as
    numpy's default).  *percentile* must be in ``[0, 100]``.
    """
    if not sorted_values:
        return 0.0
    n = len(sorted_values)
    if n == 1:
        return sorted_values[0]
    k = (percentile / 100.0) * (n - 1)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return sorted_values[int(k)]
    d0 = sorted_values[int(f)] * (c - k)
    d1 = sorted_values[int(c)] * (k - f)
    return d0 + d1


def _compute_stats(values: Sequence[float]) -> tuple[int, float, float, float, float, float]:
    """Compute (count, avg, min, max, p95, p99) from *values*.

    Returns zeros for every field when *values* is empty.
    """
    if not values:
        return 0, 0.0, 0.0, 0.0, 0.0, 0.0
    sorted_vals = sorted(values)
    count = len(sorted_vals)
    avg = sum(sorted_vals) / count
    min_val = sorted_vals[0]
    max_val = sorted_vals[-1]
    p95 = _compute_percentile(sorted_vals, 95.0)
    p99 = _compute_percentile(sorted_vals, 99.0)
    return count, avg, min_val, max_val, p95, p99


@dataclass
class LatencySample:
    """A single latency measurement for one market-data message.

    All *time fields are ``datetime`` objects in UTC (or ``None`` when the
    corresponding stage has not been reached).

    Read-only properties derive the individual latency components in
    milliseconds:

    **latency_ingest_ms**
        Time from the exchange event timestamp to the moment the raw
        message was received in our process (before parsing).  This
        captures network transit, kernel buffering, and the async event
        loop's wake-up delay.  Only meaningful when the exchange
        provides an event timestamp (most CEX order-book feeds do).

    **latency_parse_ms**
        Time spent deserialising the raw JSON message into a structured
        Python object.  In later versions this will be measured against
        alternative parsers (orjson, msgspec) to assess the benefit of a
        faster parser.

    **latency_logic_ms**
        Time spent in business logic after parsing — currently spread
        calculation and internal state updates.  This helps identify
        compute-bound hot paths.

    **latency_event_to_decision_ms**
        End-to-end time from the exchange's event timestamp to the
        completion of our decision logic.  This is the primary metric
        that determines how "stale" a potential trading signal is
        relative to the exchange's own sequence of events.
    """

    event_time_exchange: datetime | None
    exchange: str
    receive_time: datetime
    event_time_exchange_transaction: datetime | None = None
    after_parse_time: datetime | None = None
    after_logic_time: datetime | None = None

    @property
    def latency_ingest_ms(self) -> float:
        if self.event_time_exchange is None:
            return 0.0
        delta = (self.receive_time - self.event_time_exchange).total_seconds()
        return delta * 1000.0

    @property
    def latency_ingest_ms_transaction(self) -> float:
        if self.event_time_exchange_transaction is None:
            return 0.0
        delta = (self.receive_time - self.event_time_exchange_transaction).total_seconds()
        return delta * 1000.0

    @property
    def latency_parse_ms(self) -> float:
        if self.after_parse_time is None:
            return 0.0
        delta = (self.after_parse_time - self.receive_time).total_seconds()
        return delta * 1000.0

    @property
    def latency_logic_ms(self) -> float:
        if self.after_parse_time is None or self.after_logic_time is None:
            return 0.0
        delta = (self.after_logic_time - self.after_parse_time).total_seconds()
        return delta * 1000.0

    @property
    def latency_event_to_decision_ms(self) -> float:
        if self.event_time_exchange is None or self.after_logic_time is None:
            return 0.0
        delta = (self.after_logic_time - self.event_time_exchange).total_seconds()
        return delta * 1000.0

    @property
    def latency_event_to_decision_ms_transaction(self) -> float:
        if self.event_time_exchange_transaction is None or self.after_logic_time is None:
            return 0.0
        delta = (self.after_logic_time - self.event_time_exchange_transaction).total_seconds()
        return delta * 1000.0


@dataclass
class LatencyStats:
    """Aggregated statistics for a single latency component.

    Fields
    ------
    count : int
        Number of measurements in the window.
    avg_ms : float
        Arithmetic mean in milliseconds.
    min_ms : float
        Minimum observed value (ms).
    max_ms : float
        Maximum observed value (ms).
    p95_ms : float
        95th percentile (ms) — 5 % of samples are slower than this.
    p99_ms : float
        99th percentile (ms) — 1 % of samples are slower than this.
    """

    count: int = 0
    avg_ms: float = 0.0
    min_ms: float = 0.0
    max_ms: float = 0.0
    p95_ms: float = 0.0
    p99_ms: float = 0.0


@dataclass
class LatencyMetricsSnapshot:
    """Complete snapshot of all latency metrics at a point in time.

    Fields
    ------
    ingest : LatencyStats
        Stats for event → receive (network + kernel + loop delay).
    parse : LatencyStats
        Stats for raw message → parsed object (JSON deserialisation).
    logic : LatencyStats
        Stats for parsed object → decision logic completion.
    event_to_decision : LatencyStats
        Stats for end-to-end exchange event → decision logic done.
    ping_rtt : LatencyStats
        Stats for network round-trip time measured via ICMP or TCP
        ping to the exchange domain (or a nearby endpoint).
    messages_per_second : float
        Rolling throughput estimate (msg / s) based on the number of
        samples recorded in the recent window.
    timestamp : datetime
        UTC time when the snapshot was taken.
    """

    ingest: LatencyStats = field(default_factory=LatencyStats)
    ingest_transaction: LatencyStats = field(default_factory=LatencyStats)
    parse: LatencyStats = field(default_factory=LatencyStats)
    logic: LatencyStats = field(default_factory=LatencyStats)
    event_to_decision: LatencyStats = field(default_factory=LatencyStats)
    event_to_decision_transaction: LatencyStats = field(default_factory=LatencyStats)
    event_to_decision_binance: LatencyStats = field(default_factory=LatencyStats)
    event_to_decision_bybit: LatencyStats = field(default_factory=LatencyStats)
    ping_rtt: LatencyStats = field(default_factory=LatencyStats)
    ping_rtt_binance: LatencyStats = field(default_factory=LatencyStats)
    ping_rtt_bybit: LatencyStats = field(default_factory=LatencyStats)
    messages_per_second: float = 0.0
    timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


class LatencyTracker:
    """Centralised latency measurement and aggregation.

    Maintains rolling windows (bounded deques) of individual latency
    measurements per component.  The ``avg``, ``min``, and ``max``
    statistics returned by ``snapshot()`` are computed **only over the
    current rolling window** (the last *window_size* samples).  Old
    samples are silently evicted when the window is full, so long-running
    instances reflect only recent performance.

    Call ``record_sample()`` for every market-data message and
    ``record_ping_rtt()`` periodically; call ``snapshot()`` to retrieve
    aggregated statistics.

    Parameters
    ----------
    window_size : int
        Maximum number of samples retained per component.  Older samples
        are evicted once this limit is reached.  Defaults to 500.
    """

    def __init__(self, window_size: int = 500) -> None:
        self._window_size = window_size

        self._ingest_ms: deque[float] = deque(maxlen=window_size)
        self._ingest_ms_transaction: deque[float] = deque(maxlen=window_size)
        self._parse_ms: deque[float] = deque(maxlen=window_size)
        self._logic_ms: deque[float] = deque(maxlen=window_size)
        self._event_to_decision_ms: deque[float] = deque(maxlen=window_size)
        self._event_to_decision_ms_transaction: deque[float] = deque(maxlen=window_size)
        self._event_to_decision_per_exchange: dict[str, deque[float]] = {}
        self._ping_rtt_ms: deque[float] = deque(maxlen=window_size)
        self._ping_rtt_per_exchange: dict[str, deque[float]] = {}

        self._sample_times: deque[float] = deque(maxlen=window_size)

    # ── public API ────────────────────────────────────────────────────

    def record_sample(self, sample: LatencySample) -> None:
        """Record a single latency sample.

        Extracts each non-zero component from *sample* and appends it
        to the corresponding rolling window.  Also records
        ``time.monotonic()`` so that ``snapshot()`` can compute a
        messages-per-second estimate.
        """
        ingest = sample.latency_ingest_ms
        if ingest > 0.0:
            self._ingest_ms.append(ingest)
        ingest_T = sample.latency_ingest_ms_transaction
        if ingest_T > 0.0:
            self._ingest_ms_transaction.append(ingest_T)
        parse = sample.latency_parse_ms
        if parse > 0.0:
            self._parse_ms.append(parse)
        logic = sample.latency_logic_ms
        if logic > 0.0:
            self._logic_ms.append(logic)
        etd = sample.latency_event_to_decision_ms
        if etd > 0.0:
            self._event_to_decision_ms.append(etd)
        etd_T = sample.latency_event_to_decision_ms_transaction
        if etd_T > 0.0:
            self._event_to_decision_ms_transaction.append(etd_T)
        if sample.exchange and etd > 0.0:
            self._event_to_decision_per_exchange.setdefault(
                sample.exchange, deque(maxlen=self._window_size)
            ).append(etd)
        self._sample_times.append(time.monotonic())

    def record_ping_rtt(self, rtt_ms: float, exchange: str = "") -> None:
        """Record a ping round-trip time measurement (in milliseconds)."""
        self._ping_rtt_ms.append(rtt_ms)
        if exchange:
            self._ping_rtt_per_exchange.setdefault(
                exchange, deque(maxlen=self._window_size)
            ).append(rtt_ms)

    def snapshot(self) -> LatencyMetricsSnapshot:
        """Build a ``LatencyMetricsSnapshot`` from all current windows.

        Each component's stats are computed from its rolling deque.
        ``messages_per_second`` is estimated by looking at how many
        samples arrived in the last 60 seconds (or the full window if
        the window covers less time).
        """
        now = time.monotonic()

        ingest_stats = self._stats_from(self._ingest_ms)
        ingest_T_stats = self._stats_from(self._ingest_ms_transaction)
        parse_stats = self._stats_from(self._parse_ms)
        logic_stats = self._stats_from(self._logic_ms)
        etd_stats = self._stats_from(self._event_to_decision_ms)
        etd_T_stats = self._stats_from(self._event_to_decision_ms_transaction)
        ping_stats = self._stats_from(self._ping_rtt_ms)

        # messages-per-second over available window duration
        mps = 0.0
        if len(self._sample_times) >= 2:
            window_duration = now - self._sample_times[0]
            if window_duration > 0.0:
                mps = len(self._sample_times) / window_duration

        return LatencyMetricsSnapshot(
            ingest=ingest_stats,
            ingest_transaction=ingest_T_stats,
            parse=parse_stats,
            logic=logic_stats,
            event_to_decision=etd_stats,
            event_to_decision_transaction=etd_T_stats,
            event_to_decision_binance=self._stats_from(self._event_to_decision_per_exchange.get('binance', [])),
            event_to_decision_bybit=self._stats_from(self._event_to_decision_per_exchange.get('bybit', [])),
            ping_rtt=ping_stats,
            ping_rtt_binance=self._stats_from(self._ping_rtt_per_exchange.get('binance', [])),
            ping_rtt_bybit=self._stats_from(self._ping_rtt_per_exchange.get('bybit', [])),
            messages_per_second=mps,
            timestamp=datetime.now(timezone.utc),
        )

    # ── helpers ───────────────────────────────────────────────────────

    @staticmethod
    def _stats_from(values: Sequence[float]) -> LatencyStats:
        count, avg, mn, mx, p95, p99 = _compute_stats(values)
        return LatencyStats(
            count=count,
            avg_ms=avg,
            min_ms=mn,
            max_ms=mx,
            p95_ms=p95,
            p99_ms=p99,
        )
