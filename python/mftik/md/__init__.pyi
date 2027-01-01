from abc import ABC, abstractmethod
from collections.abc import Iterable
from typing import final

from mftik import Error, Info, UniversalTicker
from mftik.common.v1 import Side as Side

from . import v1 as v1

__all__ = [
    "BookError",
    "Crossed",
    "Feed",
    "Init",
    "Link",
    "NoTick",
    "NotServed",
    "NotSynced",
    "Refused",
    "Side",
    "Source",
    "v1",
]

# One price level, (price, qty). In apply_book a qty of 0 deletes it.
_Level = tuple[float, float] | list[float]

class Refused(Error): ...
class BookError(Error): ...
class NotServed(BookError): ...
class NotSynced(BookError): ...
class Crossed(BookError): ...
class NoTick(BookError): ...

@final
class Init:
    def __new__(cls, *, instance: str = ..., params: bytes = ...) -> Init: ...
    @property
    def instance(self, /) -> str: ...
    @property
    def params(self, /) -> bytes: ...

@final
class Feed:
    def __new__(cls, *, topic: str, info: Info) -> Feed: ...
    @property
    def key(self, /) -> str: ...
    @property
    def topic(self, /) -> str: ...
    @property
    def ticker(self, /) -> UniversalTicker: ...
    @property
    def info(self, /) -> Info: ...
    def __eq__(self, other: object, /) -> bool: ...
    def __hash__(self, /) -> int: ...

class Link:
    def __new__(cls, link: object) -> Link: ...
    def __init__(self, link: object) -> None: ...
    @property
    def epoch(self, /) -> int: ...
    def up(self, /) -> None: ...
    def feeds(self, /) -> list[Feed]: ...
    async def changed(self) -> None: ...
    def subscribed(self, /, feed: Feed) -> None: ...
    def waiting(self, /, feed: Feed, reason: str) -> None: ...
    def refuse(self, /, feed: Feed, reason: str) -> None: ...
    def trade(
        self,
        /,
        feed: Feed,
        *,
        price: float,
        qty: float,
        side: Side,
        trade_id: str = ...,
        exch_ts_ns: int = 0,
    ) -> bool: ...
    def agg_trade(
        self,
        /,
        feed: Feed,
        *,
        price: float,
        qty: float,
        side: Side,
        trade_id: str = ...,
        first_trade_id: str = ...,
        last_trade_id: str = ...,
        match_count: int = 0,
        exch_ts_ns: int = 0,
    ) -> bool: ...
    def best_quote(
        self,
        /,
        feed: Feed,
        *,
        bid: float,
        bid_qty: float,
        ask: float,
        ask_qty: float,
        exch_ts_ns: int = 0,
    ) -> bool: ...
    def kline(
        self,
        /,
        feed: Feed,
        *,
        interval: str,
        open_time_ns: int,
        open: float,
        high: float,
        low: float,
        close: float,
        volume: float,
        closed: bool,
        quote_volume: float | None = None,
        exch_ts_ns: int = 0,
    ) -> bool: ...
    def ticker(
        self,
        /,
        feed: Feed,
        *,
        last: float | None = None,
        open_24h: float | None = None,
        high_24h: float | None = None,
        low_24h: float | None = None,
        volume_24h: float | None = None,
        quote_volume_24h: float | None = None,
        change_pct_24h: float | None = None,
        exch_ts_ns: int = 0,
    ) -> bool: ...
    def liquidation(
        self,
        /,
        feed: Feed,
        *,
        side: Side,
        price: float,
        qty: float,
        exch_ts_ns: int = 0,
    ) -> bool: ...
    def funding_rate(
        self,
        /,
        feed: Feed,
        *,
        rate: float,
        next_funding_ns: int,
        interval_s: int | None = None,
        exch_ts_ns: int = 0,
    ) -> bool: ...
    def open_interest(
        self,
        /,
        feed: Feed,
        *,
        open_interest: float,
        open_interest_value: float | None = None,
        exch_ts_ns: int = 0,
    ) -> bool: ...
    def greeks(
        self,
        /,
        feed: Feed,
        *,
        delta: float | None = None,
        gamma: float | None = None,
        vega: float | None = None,
        theta: float | None = None,
        rho: float | None = None,
        mark_iv: float | None = None,
        bid_iv: float | None = None,
        ask_iv: float | None = None,
        mark_price: float | None = None,
        underlying_price: float | None = None,
        exch_ts_ns: int = 0,
    ) -> bool: ...
    def mark_price(
        self,
        /,
        feed: Feed,
        *,
        mark_price: float,
        index_price: float | None = None,
        exch_ts_ns: int = 0,
    ) -> bool: ...
    def reset_book(
        self,
        /,
        feed: Feed,
        bids: Iterable[_Level],
        asks: Iterable[_Level],
        *,
        exch_ts_ns: int = 0,
    ) -> tuple[float | None, float | None]: ...
    def apply_book(
        self,
        /,
        feed: Feed,
        bids: Iterable[_Level],
        asks: Iterable[_Level],
        *,
        exch_ts_ns: int = 0,
    ) -> tuple[float | None, float | None]: ...
    def lose_book(self, /, feed: Feed) -> None: ...

class Source(ABC):
    init: Init
    def __init__(self, init: Init) -> None: ...
    @abstractmethod
    def accept(self, feed: Feed) -> None: ...
    @abstractmethod
    async def connect(self, link: Link) -> None: ...
