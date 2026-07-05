from __future__ import annotations


def format_bps(value: float) -> str:
    """Format a spread value in basis points with one decimal."""
    return f"{value:.1f}"


def format_ms(value: float) -> str:
    """Format a latency value in milliseconds with two decimals."""
    if value < 1.0:
        return f"{value * 1000:.0f}µs"
    return f"{value:.2f}ms"


def arrow_up() -> str:
    return "↑"


def arrow_down() -> str:
    return "↓"


def arrow_flat() -> str:
    return "→"


def spread_arrow(current: float, previous: float | None) -> str:
    if previous is None:
        return arrow_flat()
    if current > previous:
        return arrow_up()
    if current < previous:
        return arrow_down()
    return arrow_flat()
