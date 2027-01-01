"""``mftik.md`` without a shim: what ``python -m mftik.md.run`` does with a class (E09-05).

The worker as a process is ``crates/mftik-md/tests/worker.rs``, run with
``MFTIK_PYTHON``.
"""

from __future__ import annotations

import asyncio
import contextlib
import io
import os
import subprocess
import sys
import unittest

import mftik
from mftik import md
from mftik.md.run import _Worker, describe, load_source


class Good(md.Source):
    def accept(self, feed: md.Feed) -> None:
        if feed.topic == "kline_1m":
            raise md.Refused("no klines here")
        if feed.topic == "ticker":
            raise KeyError("ticker")
        if feed.topic == "greeks":
            return False  # type: ignore[return-value]

    async def connect(self, link: md.Link) -> None:
        raise ConnectionError("gone")


class AsyncAccept(Good):
    async def accept(self, feed: md.Feed) -> None: ...


class SyncConnect(Good):
    def connect(self, link: md.Link) -> None: ...


class NoConnect(md.Source):
    def accept(self, feed: md.Feed) -> None: ...


class Exits(Good):
    def __init__(self, init: md.Init) -> None:
        sys.exit("bad params")


def feed(topic: str) -> md.Feed:
    ticker = mftik.UniversalTicker(venue="Mexc", category="Spot", symbol="BTCUSDT")
    return md.Feed(topic=topic, info=mftik.Info(ticker=ticker, uid=7, status="TRADABLE"))


class Host:
    """``_Host`` with the questions given beforehand."""

    def __init__(self, asks: list[tuple[str, object]]) -> None:
        self.answers: list[object] = []
        self.asks = [(kind, arg, self.answers.append) for kind, arg in asks]

    def take(self):
        asks, self.asks = self.asks, []
        return asks


class LoadTests(unittest.TestCase):
    def test_a_class_the_worker_cannot_run(self):
        self.assertIs(load_source(f"{__name__}:Good"), Good)
        for name, text in (
            ("AsyncAccept", "accept is async"),
            ("SyncConnect", "connect is not async"),
            ("LoadTests", "is not a mftik.md.Source"),
            ("feed", "is not a mftik.md.Source"),
        ):
            with self.subTest(name=name), self.assertRaises(TypeError) as caught:
                load_source(f"{__name__}:{name}")
            self.assertIn(text, str(caught.exception))
        with self.assertRaises(ValueError):
            load_source("no-colon")


class AnswerTests(unittest.TestCase):
    def ask(self, source_class: type[md.Source] | None, *asks: tuple[str, object]):
        host = Host([("open", md.Init(instance="tw", params=b"{}")), *asks])
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            _Worker(host, source_class, "load x: boom")._turn()
        return host.answers, stderr.getvalue()

    def test_open(self):
        self.assertEqual(self.ask(Good), ([None], ""))
        self.assertEqual(self.ask(None), (["load x: boom"], ""))
        answers, stderr = self.ask(Exits)
        self.assertEqual(answers, ["SystemExit: bad params"])
        self.assertIn("Traceback", stderr)
        answers, _ = self.ask(NoConnect)
        self.assertIn("abstract method", answers[0])

    def test_accept(self):
        topics = ("trade", "kline_1m", "ticker", "greeks")
        answers, stderr = self.ask(Good, *(("accept", feed(topic)) for topic in topics))
        self.assertEqual(
            answers,
            [
                None,
                None,
                "no klines here",
                "KeyError: 'ticker'",
                "TypeError: accept returned False, want None or an exception",
            ],
        )
        # A refusal is an answer, not a bug.
        self.assertNotIn("Refused", stderr)
        self.assertIn("KeyError", stderr)

    def test_a_task_group_is_named_by_what_failed_in_it(self):
        group = ExceptionGroup("a", [ExceptionGroup("b", [ConnectionError("gone")]), KeyError(1)])
        self.assertEqual(describe(group), "ConnectionError: gone")

    def test_the_same_failure_has_one_traceback(self):
        answers: list[object] = []

        async def twice() -> None:
            worker = _Worker(Host([]), Good, "")
            worker._open(md.Init())
            for _ in range(2):
                await worker._connect(None, answers.append)  # type: ignore[arg-type]

        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            asyncio.run(twice())
        self.assertEqual(answers, ["ConnectionError: gone"] * 2)
        self.assertEqual(stderr.getvalue().count("Traceback"), 1)


class TypeTests(unittest.TestCase):
    def test_feed(self):
        trade = feed("trade")
        self.assertEqual(
            (str(trade), repr(trade), trade.topic, str(trade.ticker)),
            (
                "trade.Mexc_Spot_BTCUSDT",
                "Feed(trade.Mexc_Spot_BTCUSDT)",
                "trade",
                "Mexc_Spot_BTCUSDT",
            ),
        )
        self.assertEqual((trade.info.uid, trade.info.status), (7, "TRADABLE"))
        self.assertEqual({trade: 1}[feed("trade")], 1)
        self.assertNotEqual(trade, feed("bestquote"))
        self.assertNotEqual(trade, trade.key)

    def test_init_does_not_show_its_params(self):
        init = md.Init(instance="tw", params=b'{"key": "secret"}')
        self.assertEqual(init.params, b'{"key": "secret"}')
        self.assertEqual(repr(init), "Init(instance='tw', params=<17 bytes>)")

    def test_a_strategy_does_not_import_asyncio(self):
        code = "import sys, mftik.md; sys.exit('asyncio' in sys.modules)"
        self.assertEqual(subprocess.run([sys.executable, "-c", code], check=False).returncode, 0)

    def test_without_a_shim_it_exits(self):
        env = {key: value for key, value in os.environ.items() if not key.startswith("MFTIKO_")}
        proc = subprocess.run(
            [sys.executable, "-m", "mftik.md.run", "json:JSONDecoder"],
            env=env,
            capture_output=True,
            timeout=20,
            check=False,
            stdin=subprocess.DEVNULL,
        )
        self.assertEqual(proc.returncode, 1)
        self.assertIn(b"no control fd", proc.stderr)


if __name__ == "__main__":
    unittest.main()
