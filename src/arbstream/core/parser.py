from __future__ import annotations

import json
from abc import ABC, abstractmethod
from typing import Any


class JsonParserBase(ABC):
    """Abstract base for JSON deserialisers.

    Subclasses must implement ``loads()``; integration points for latency
    measurement are provided via the ``latency_hook`` callback mechanism
    (see ``ParsedMessage``).
    """

    @abstractmethod
    def loads(self, raw: str | bytes) -> Any:
        ...

    @property
    @abstractmethod
    def name(self) -> str:
        """Human-readable parser name, used for metrics labels."""
        ...


class StdJsonParser(JsonParserBase):
    """Standard-library ``json`` parser.

    This is the baseline backend.  It is universally available and
    correct, but not the fastest option.  Later we will add
    ``OrjsonParser`` (and possibly ``MsgspecParser``) so that latency
    comparisons can be made on the same data stream.
    """

    @property
    def name(self) -> str:
        return "json"

    def loads(self, raw: str | bytes) -> Any:
        return json.loads(raw)


class OrjsonParser(JsonParserBase):
    """Parser backed by the ``orjson`` library.

    ``orjson`` is typically 2-4x faster than the standard ``json`` module
    for deserialising realistic market-data payloads.  Raises
    ``ImportError`` if ``orjson`` is not installed.
    """

    def __init__(self) -> None:
        try:
            import orjson  # noqa: F401
        except ImportError as exc:
            raise ImportError(
                "orjson is not installed.  Install with: pip install orjson"
            ) from exc
        self._orjson = orjson

    @property
    def name(self) -> str:
        return "orjson"

    def loads(self, raw: str | bytes) -> Any:
        return self._orjson.loads(raw)
