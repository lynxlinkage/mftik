"""The source of crates/mftik-md/tests/worker.rs, in Python. Its venue speaks one line a command."""

import asyncio
import time

import mftik
from mftik import log
from mftik.md import (
    BookError,
    Crossed,
    Feed,
    Init,
    Link,
    NotServed,
    NotSynced,
    Refused,
    Side,
    Source,
)


class Scripted(Source):
    def __init__(self, init: Init):
        self.address = init.params.decode()
        if not self.address:
            raise ValueError("params: no venue")

    def accept(self, feed: Feed) -> None:
        if feed.topic not in ("trade", "orderbook_delta"):
            raise Refused("no such topic here")

    async def connect(self, link: Link) -> None:
        host, port = self.address.split(":")
        reader, writer = await asyncio.open_connection(host, int(port))
        link.up()
        log.info("connected", epoch=link.epoch)
        subs: dict[str, Feed] = {}
        line = asyncio.ensure_future(reader.readline())
        while True:
            now = {feed.key: feed for feed in link.feeds()}
            for key in sorted(subs.keys() - now.keys()):
                writer.write(f"unsub {key}\n".encode())
            for key in sorted(now.keys() - subs.keys()):
                writer.write(f"sub {key}\n".encode())
            subs = now
            changed = asyncio.ensure_future(link.changed())
            await asyncio.wait((line, changed), return_when=asyncio.FIRST_COMPLETED)
            changed.cancel()
            if line.done():
                if not line.result():
                    raise ConnectionError("the venue hung up")
                self.command(link, subs, line.result().decode().split())
                line = asyncio.ensure_future(reader.readline())

    def command(self, link: Link, subs: dict[str, Feed], words: list[str]) -> None:
        match words:
            case ["block", ms]:
                time.sleep(int(ms) / 1000)
            case ["burn", ms]:  # the same, and the GIL is taken
                end = time.monotonic() + int(ms) / 1000
                while time.monotonic() < end:
                    pass
            case ["hold"]:  # C code that never gives the GIL back
                sum(range(10**11))
            case ["panic"]:
                raise RuntimeError("told to")
            case ["exit"]:
                raise SystemExit(3)
            case [_, key, *_] if key not in subs:
                pass
            case ["events", key]:
                self.events(link, subs[key])
            case ["errors", trade, book]:
                self.errors(link, subs[trade], subs[book])
            case ["ack", key]:
                link.subscribed(subs[key])
            case ["trade", key, trade_id]:
                link.trade(subs[key], price=1, qty=1, side=Side.SIDE_BUY, trade_id=trade_id)
            case ["reset", key, bid, ask]:
                link.reset_book(subs[key], [(float(bid), 1)], [(float(ask), 1)])
            case _:
                raise ValueError(words)

    def events(self, link: Link, feed: Feed) -> None:
        """One of each, with a different number in every field."""
        sent = [
            link.agg_trade(
                feed,
                price=1.5,
                qty=2.5,
                side=Side.SIDE_SELL,
                trade_id="a",
                first_trade_id="b",
                last_trade_id="c",
                match_count=3,
                exch_ts_ns=4,
            ),
            link.best_quote(feed, bid=1.5, bid_qty=2.5, ask=3.5, ask_qty=4.5, exch_ts_ns=5),
            link.kline(
                feed,
                interval="1m",
                open_time_ns=1,
                open=2.5,
                high=3.5,
                low=4.5,
                close=5.5,
                volume=6.5,
                closed=True,
                quote_volume=7.5,
                exch_ts_ns=8,
            ),
            link.ticker(
                feed,
                last=1.5,
                open_24h=2.5,
                high_24h=3.5,
                low_24h=4.5,
                volume_24h=5.5,
                quote_volume_24h=6.5,
                change_pct_24h=7.5,
                exch_ts_ns=8,
            ),
            link.ticker(feed, last=0),
            link.liquidation(feed, side=Side.SIDE_BUY, price=1.5, qty=2.5, exch_ts_ns=3),
            link.funding_rate(feed, rate=1.5, next_funding_ns=2, interval_s=3, exch_ts_ns=4),
            link.open_interest(feed, open_interest=1.5, open_interest_value=2.5, exch_ts_ns=3),
            link.greeks(
                feed,
                delta=1.5,
                gamma=2.5,
                vega=3.5,
                theta=4.5,
                rho=5.5,
                mark_iv=6.5,
                bid_iv=7.5,
                ask_iv=8.5,
                mark_price=9.5,
                underlying_price=10.5,
                exch_ts_ns=11,
            ),
            link.mark_price(feed, mark_price=1.5, index_price=2.5, exch_ts_ns=3),
        ]
        assert all(sent), sent

    def errors(self, link: Link, trade: Feed, book: Feed) -> None:
        good = {"price": 1, "qty": 1, "side": Side.SIDE_BUY}
        raises(ValueError, lambda: link.trade(trade, **good | {"price": float("nan")}))
        raises(ValueError, lambda: link.trade(trade, **good | {"qty": float("inf")}))
        raises(ValueError, lambda: link.trade(trade, **good | {"side": 9}))
        raises(TypeError, lambda: link.trade(trade, **good | {"side": True}))
        raises(TypeError, lambda: link.trade(trade, **good | {"price": "1"}))
        raises(ValueError, lambda: link.ticker(trade, last=float("nan")))
        raises(NotSynced, lambda: link.apply_book(book, [(1, 1)], []))
        raises(TypeError, lambda: link.reset_book(book, [(1, 1, 1)], []))
        raises(ValueError, lambda: link.reset_book(book, [(1, float("nan"))], []))
        # A list, a dict's items, and a generator are all levels.
        assert link.reset_book(book, [[1.0, 1]], {1.02: 1}.items(), exch_ts_ns=9) == (1.0, 1.02)
        assert link.apply_book(book, (p for p in [(1.01, 2)]), ()) == (1.01, 1.02)
        assert link.apply_book(book, [], [(1.02, 0)]) == (1.01, None)
        raises(Crossed, lambda: link.apply_book(book, [], [(1.0, 1)]))
        raises(NotSynced, lambda: link.apply_book(book, [(1, 1)], []))
        stranger = Feed(topic="trade", info=mftik.Info(ticker=ticker("ETHUSDT")))
        assert not link.trade(stranger, **good)
        raises(NotServed, lambda: link.reset_book(stranger, [], []))
        assert issubclass(NotServed, BookError) and issubclass(BookError, mftik.Error)
        log.info("errors checked")
        link.trade(trade, trade_id="checked", **good)


def ticker(symbol: str) -> mftik.UniversalTicker:
    return mftik.UniversalTicker(venue="Mexc", category="Spot", symbol=symbol)


def raises(kind: type[Exception], call) -> None:
    try:
        call()
    except kind:
        return
    raise AssertionError(f"no {kind.__name__}")
