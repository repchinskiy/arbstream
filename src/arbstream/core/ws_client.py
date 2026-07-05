from __future__ import annotations

import asyncio
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable
from typing import Any

OnMessage = Callable[[str], Awaitable[None]]


class BaseWsClient(ABC):
    """Abstract asynchronous WebSocket client.

    Subclasses implement the actual network I/O.  The public entry
    point is ``connect_and_listen()`` which loops over incoming
    messages and forwards each raw text payload to *on_message*.

    This design allows swapping the transport backend (standard
    ``websockets``, ``aiohttp``, or future high-performance backends
    such as ``picows`` / Rust bindings) without changing the rest of
    the application.

    Parameters
    ----------
    url : str
        WebSocket endpoint URL (e.g. ``wss://fstream.binance.com/ws``).
    name : str
        Human-readable client name for logging / metrics labels.
    reconnect : bool
        Whether to automatically reconnect on unexpected disconnect.
    **kwargs : Any
        Backend-specific extra arguments.
    """

    def __init__(self, url: str, *, name: str, reconnect: bool = True, subscriptions: list[str] | None = None, **kwargs: Any) -> None:
        self._url = url
        self._name = name
        self._reconnect = reconnect
        self._subscriptions = subscriptions or []
        self._extra = kwargs

    @property
    def name(self) -> str:
        return self._name

    @abstractmethod
    async def connect_and_listen(self, on_message: OnMessage) -> None:
        """Connect to *url* and forward every incoming message to *on_message*.

        This method should only return when the connection is
        permanently closed (e.g. on shutdown or after giving up on
        reconnection).

        Parameters
        ----------
        on_message : Callable[[str], Awaitable[None]]
            Async callback invoked with each raw message string.
        """
        ...


class StandardWsClient(BaseWsClient):
    """WebSocket client built on the ``websockets`` library.

    This is the default backend for the PoC.  It handles connection
    lifecycle, reads text messages in a loop, and optionally reconnects
    on error with a short back-off.

    Later we may introduce ``HighPerfWsClient`` using ``picows`` or
    Rust-based implementations for microsecond-level latency
    optimisations.
    """

    DELAY_MIN = 1.0
    DELAY_MAX = 30.0

    async def connect_and_listen(self, on_message: OnMessage) -> None:
        from websockets import connect

        delay = self.DELAY_MIN
        while True:
            try:
                async with connect(self._url, max_size=2**23) as ws:
                    delay = self.DELAY_MIN
                    for sub in self._subscriptions:
                        await ws.send(sub)
                    async for raw in ws:
                        if isinstance(raw, bytes):
                            raw = raw.decode("utf-8", errors="replace")
                        await on_message(raw)
            except asyncio.CancelledError:
                break
            except Exception:
                if not self._reconnect:
                    raise
                await asyncio.sleep(delay)
                delay = min(delay * 2, self.DELAY_MAX)
