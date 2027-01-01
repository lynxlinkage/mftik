"""The Python standard conformance source (mftiko PROTOCOL §13), on ``mftik.md``.

A made-up market, the same as ``examples/rust/md_conform``, so the check needs no
venue and no network. CI runs it under ``mftiko-conformance -plane md``.

It serves ``trade``, ``bestquote``, and ``orderbook_delta`` of any instrument that
has a ``price_tick``. ``params`` are optional: ``{"every_ms": 20, "lose_every": 50}``.
SIGUSR1 drops the connection, for the ``reconnect`` check.
"""

from __future__ import annotations

import asyncio
import json
import random
import signal
import time
from dataclasses import dataclass, field

from mftik import log
from mftik.md import BookError, Feed, Init, Link, Refused, Side, Source

DEPTH = 10

Levels = dict[int, float]


class MdConform(Source):
    def __init__(self, init: Init) -> None:
        params = json.loads(init.params or b"{}")
        self.every_s = params.get("every_ms", 20) / 1000
        self.lose_every = params.get("lose_every", 50)
        self.drop = asyncio.Event()
        asyncio.get_running_loop().add_signal_handler(signal.SIGUSR1, self.drop.set)

    def accept(self, feed: Feed) -> None:
        if feed.topic not in ("trade", "bestquote", "orderbook_delta"):
            raise Refused("only trade, bestquote, and orderbook_delta")
        if feed.info.filters.get("price_tick", 0) <= 0:
            raise Refused("no price_tick")

    async def connect(self, link: Link) -> None:
        # A real source dials here, and calls up() once the venue has answered.
        link.up()
        connection = Connection(link, self.lose_every)
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(connection.follow())
            tasks.create_task(connection.read(self.every_s))
            tasks.create_task(self.dropped())

    async def dropped(self) -> None:
        await self.drop.wait()
        self.drop.clear()
        raise ConnectionError("dropped by SIGUSR1")


@dataclass
class Listed:
    """One instrument, and the feeds of it that are asked for."""

    market: Market
    feeds: list[Feed] = field(default_factory=list)
    # The last update the published book has in it. None needs a snapshot.
    book: int | None = None


class Connection:
    """One connection's subscriptions."""

    def __init__(self, link: Link, lose_every: int) -> None:
        self.link = link
        self.lose_every = lose_every
        self.listed: dict[str, Listed] = {}

    async def follow(self) -> None:
        """Keep the subscriptions what the platform asks for."""
        while True:
            wanted: dict[str, list[Feed]] = {}
            for feed in self.link.feeds():
                # A real source subscribes here, and says so when the venue answers.
                self.link.subscribed(feed)
                wanted.setdefault(str(feed.ticker), []).append(feed)
            for ticker in self.listed.keys() - wanted.keys():
                del self.listed[ticker]
            for ticker, feeds in wanted.items():
                if ticker not in self.listed:
                    tick = feeds[0].info.filters["price_tick"]
                    self.listed[ticker] = Listed(Market(tick, f"{ticker}/{self.link.epoch}"))
                self.listed[ticker].feeds = feeds
            await self.link.changed()

    async def read(self, every_s: float) -> None:
        while True:
            await asyncio.sleep(every_s)
            for listed in self.listed.values():
                self.step(listed)

    def step(self, listed: Listed) -> None:
        now = time.time_ns()
        market = listed.market
        bids, asks = market.step()
        # The venue leaves one out on purpose, for the book to notice.
        lost = self.lose_every > 0 and market.id % self.lose_every == 0
        taken = market.deal()
        for feed in listed.feeds:
            if feed.topic == "trade":
                if taken is not None:
                    price, qty, side = taken
                    self.link.trade(
                        feed,
                        price=price,
                        qty=qty,
                        side=side,
                        trade_id=str(market.deals),
                        exch_ts_ns=now,
                    )
            elif feed.topic == "bestquote":
                (bid, bid_qty), (ask, ask_qty) = market.best()
                self.link.best_quote(
                    feed, bid=bid, bid_qty=bid_qty, ask=ask, ask_qty=ask_qty, exch_ts_ns=now
                )
            elif not lost:
                self.book(listed, feed, bids, asks, now)

    def book(
        self,
        listed: Listed,
        feed: Feed,
        bids: list[tuple[float, float]],
        asks: list[tuple[float, float]],
        now: int,
    ) -> None:
        """Publish one update, or what it takes to have a book again."""
        market, last = listed.market, listed.book
        listed.book = None
        try:
            if last is None:
                self.link.reset_book(feed, *market.snapshot(), exch_ts_ns=now)
            elif market.id == last + 1:
                self.link.apply_book(feed, bids, asks, exch_ts_ns=now)
            else:
                # An update is missing. The next step has the snapshot, as a venue's
                # answer would come later.
                self.link.lose_book(feed)
                return
        except BookError as exc:
            log.warn("book", feed=feed.key, error=str(exc))
            return
        listed.book = market.id


class Market:
    """The made-up venue: a random walk with a book of ten levels a side.

    Prices are in ticks. The same seed gives the same market.
    """

    def __init__(self, tick: float, seed: str) -> None:
        self.tick = tick
        self.random = random.Random(seed)
        self.mid = 1_000_000
        self.id = 0
        self.deals = 0
        self.bids: Levels = {}
        self.asks: Levels = {}
        self.step()

    def step(self) -> tuple[list[tuple[float, float]], list[tuple[float, float]]]:
        """One increment: each level that changed with its new size, 0 to delete it."""
        self.mid += self.random.randint(-1, 1)
        self.id += 1
        old = self.bids, self.asks
        self.bids = self.requote(old[0], range(self.mid - 1, self.mid - 1 - DEPTH, -1))
        self.asks = self.requote(old[1], range(self.mid + 1, self.mid + 1 + DEPTH))
        return self.changes(old[0], self.bids), self.changes(old[1], self.asks)

    def requote(self, old: Levels, prices: range) -> Levels:
        touched = self.random.choice(prices)
        return {
            price: old[price]
            if price in old and price != touched
            else self.random.randint(1, 1000) / 100
            for price in prices
        }

    def changes(self, old: Levels, new: Levels) -> list[tuple[float, float]]:
        gone = [(price * self.tick, 0.0) for price in old if price not in new]
        return gone + [(p * self.tick, size) for p, size in new.items() if old.get(p) != size]

    def snapshot(self) -> tuple[list[tuple[float, float]], list[tuple[float, float]]]:
        return self.changes({}, self.bids), self.changes({}, self.asks)

    def best(self) -> tuple[tuple[float, float], tuple[float, float]]:
        bid, ask = self.mid - 1, self.mid + 1
        return (bid * self.tick, self.bids[bid]), (ask * self.tick, self.asks[ask])

    def deal(self) -> tuple[float, float, Side] | None:
        """A taker takes from the best price, on two steps out of three."""
        bid, ask = self.best()
        side = self.random.choice((None, Side.SIDE_BUY, Side.SIDE_SELL))
        if side is None:
            return None
        self.deals += 1
        return (*(ask if side is Side.SIDE_BUY else bid), side)
