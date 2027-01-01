# Market data of your own

A strategy's market data comes from the platform's built-in workers, or from a program of yours that the session names under `sources` ([Session spec](session.md)). That program is an MD worker (mftiko PROTOCOL §13, mftiko v0.9.0 or later). Use it for a venue or an encoding the platform does not have. `mftik.md` is the library for writing one. You write two methods: which feeds the source can serve, and one connection to the venue. The rest of §13 is in Rust: the control socket, NATS, the instrument rows, `conn_epoch` and `seq`, the envelope, tapes, books, and the answers to `md.view`.

The strategy does not change. Its hooks, its local book, and `tape` are the same whichever program publishes the feed.

The listings are from `examples/python/md_conform`, a made-up market that needs no venue. CI checks it against the whole contract.

## A source

A source is a subclass of `Source`. The worker builds it once, with the session's `Init`: `instance` is the MD instance, and `params` is the JSON object of the `sources` entry as bytes, empty when there is none.

```python examples/python/md_conform/md_conform.py:28-54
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
```

**`params` is in the clear.** The platform stores it, shows it, and keeps it in the session's record. An API key in it should only be able to read market data. Do not log it.

An exception from `__init__`, or from importing the module, fails the worker's Init. The trader sees the exception's type and text, so the text must not quote a key.

### accept

`accept` returns `None` for a feed the source can serve, and raises `Refused` with the reason for one it cannot. A `Feed` has `topic`, `ticker`, and `key`, which is the two with a dot between them. `info` is the instrument's `Info`: `exch_ticker` is the venue's own spelling, and `filters` has `price_tick`.

The platform ends every session that asked for a refused feed. So refuse a topic the venue does not have, and never because the venue is not connected yet. `accept` is asked once, when the feed comes onto the list or its `exch_ticker` changes. Another exception also refuses the feed, with the type and the text as the reason and the traceback on stderr. A return value other than `None` counts as a mistake and refuses it too.

### connect

`connect` is one connection to the venue. Dial, call `up` once the venue has answered, serve `feeds`, and return or raise when the connection is gone. It is called again with the next `conn_epoch`, which is `epoch` on the `Link`: at once after a connection that came up, otherwise after 1 second, doubling up to 30. An exception ends the connection, not the worker. Its text is logged each time, and its traceback once, until the error is a different one.

A worker has one connection at a time. A venue that closes connections after a day leaves a short gap.

## Subscriptions

`feeds` is the list to serve now: on the platform's list, accepted, and tradable. `changed` waits until that list may be different. Compare the list with what is subscribed, and make up the difference.

```python examples/python/md_conform/md_conform.py:75-90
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
```

Say what became of each subscription:

| Call | When | What the platform does |
| --- | --- | --- |
| `subscribed` | The venue accepted the subscription | A session that waits for the feed can start |
| `waiting` | Not yet, and why | A session goes on waiting, up to its `deps_timeout_s`. One that runs goes on |
| `refuse` | Never, and why | Every session that asked for the feed ends |

Use `waiting` whenever trying again could work: a rate limit, a venue in maintenance, an answer that does not say why. `refuse` is `accept` for something only the venue knows, such as a symbol it has dropped.

Two `Feed` objects with the same `key` are equal, so a feed can be a dict key. A halted instrument leaves `feeds` and comes back. Its `uid` can change when it is listed again. The library puts the current one on each event.

## Events

There is one method for each kind of event. All take the `Feed` and keyword arguments, named after the fields of the message in `mftik.md.v1`, and return whether the event was published. `False` means that the connection does not serve the feed any more.

| Method | Topic | Required | Optional |
| --- | --- | --- | --- |
| `trade` | `trade` | `price`, `qty`, `side` | `trade_id` |
| `agg_trade` | `aggtrade` | `price`, `qty`, `side` | `trade_id`, `first_trade_id`, `last_trade_id`, `match_count` |
| `best_quote` | `bestquote` | `bid`, `bid_qty`, `ask`, `ask_qty` | |
| `kline` | `kline_1m` and so on | `interval`, `open_time_ns`, `open`, `high`, `low`, `close`, `volume`, `closed` | `quote_volume` |
| `ticker` | `ticker` | | `last`, `open_24h`, `high_24h`, `low_24h`, `volume_24h`, `quote_volume_24h`, `change_pct_24h` |
| `liquidation` | `liquidation` | `side`, `price`, `qty` | |
| `funding_rate` | `funding_rate` | `rate`, `next_funding_ns` | `interval_s` |
| `open_interest` | `open_interest` | `open_interest` | `open_interest_value` |
| `greeks` | `greeks` | | `delta`, `gamma`, `vega`, `theta`, `rho`, `mark_iv`, `bid_iv`, `ask_iv`, `mark_price`, `underlying_price` |
| `mark_price` | `mark_price` | `mark_price` | `index_price` |

Each also takes `exch_ts_ns`, the venue's time in nanoseconds. Leave it out when the venue sends none.

Quantities are in the units of the instrument: contracts times `contract_size`. `side` is a `Side`. It is the taker's on a trade, and the side of the closed position on a liquidation. Leave out an optional field that the venue did not send. Do not pass 0 for it. A price or a quantity is a number, so convert the strings of a JSON venue with `float`. `nan` and `inf` raise `ValueError`.

## Books

A feed of `orderbook_delta` is a whole book and then increments. `reset_book` publishes a whole book. It comes first on every connection, after every loss, and after a halt. `apply_book` publishes what changed: a level is `(price, qty)` with the new quantity, and a quantity of 0 deletes it. Both return the best bid and the best ask after the update. Either can be `None`.

Publish an increment only when it follows the last one. Most venues number their updates. When a number is missing, call `lose_book`, get a snapshot from the venue, and call `reset_book`. Until then the platform answers a strategy that asks for the book with `not_synced`, which is better than a wrong book.

```python examples/python/md_conform/md_conform.py:133-149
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
```

A book that was not published raises a subclass of `BookError`:

| Exception | Meaning |
| --- | --- |
| `NotServed` | The connection does not serve the feed: it left the list, its instrument is halted, or the connection is gone |
| `NotSynced` | There was no `reset_book` since the connection came up, the last loss, or the last halt |
| `Crossed` | The best bid would be at or above the best ask, so an update was missed. The book is dropped |
| `NoTick` | The instrument has no usable `price_tick` |

After any of them but `NotServed` the book needs a `reset_book`. Levels are told apart by `price_tick`, so 99.99 and 99.99000000000001 are one level.

## The event loop

`python -m mftik.md.run module:Class` runs the source on an asyncio loop on the main thread. `__init__`, `accept`, and `connect` are all called there, so they share state without locks, and `add_signal_handler` works. Use the `Link` only on that loop.

The control socket, NATS, and `md.view` are on native threads that do not take the GIL. A slow decode delays your own events and nothing else. Parsing a small JSON trade and publishing it takes a few microseconds on one core. A source that cannot keep up should run as several `sources` entries that split the feeds.

`log` from `mftik` writes the worker's log. Its `component` is the class name.

## Check it

`mftiko-conformance -plane md` runs the worker against the contract. It stands in for the platform, and the market data is the source's own. `scripts/install-mftiko-conformance` in this repository installs the version this SDK was checked with. Linux only.

```bash examples/python/md_conform/README.md:12-16
mftiko-conformance -plane md \
  -feeds trade.BinanceUM_Perp_BTCUSDT,orderbook_delta.BinanceUM_Perp_BTCUSDT,bestquote.BinanceUM_Perp_BTCUSDT \
  -disrupt 'kill -USR1 $WORKER_PID' \
  -env PYTHONPATH=examples/python/md_conform \
  -- python -m mftik.md.run md_conform:MdConform
```

`-feeds` names feeds of your venue that are busy enough to publish within 30 seconds. `-params` is the JSON object for `Init.params`. `-disrupt` is a shell command that breaks the connection to the venue. Without it the `reconnect` check is skipped, and the tool still exits 0. All 19 checks should say `pass`.

`Feed` and `Init` can be constructed, so a unit test can call `accept`: `Feed(topic="trade", info=Info(ticker=..., filters={"price_tick": 0.01}))`.

## Pack and declare it

`python -m mftik.pack -kind md.conn` packs a source. The rest of the command is a strategy's ([Pack and deploy](pack.md)).

```bash examples/python/md_conform/README.md:22-23
python -m mftik.pack -kind md.conn -dir examples/python/md_conform -target md_conform:MdConform \
  -name md_conform -repo registry.example/acme/md_conform
```

The session names the image under `sources`, and each feed that comes from it says so:

```yaml examples/python/md_conform/session.yaml:9-17
sources:
  - name: made-up
    repository: ghcr.io/lynxlinkage/sources/md_conform
    ref: v2.2.0
    params: {every_ms: 100}
feeds:
  - feed: orderbook_delta.BinanceUM_Perp_BTCUSDT
    md_instance: md-jp-1
    source: made-up
```

The MD instance has to allow declared sources, and the platform's symbol service has to list the instrument. A feed of an instrument it does not list is refused with `not listed`.

## Trading accounts

There is no library for a TD worker, the program that trades an account (mftiko PROTOCOL §14). `mftik.pack -kind td.account -target worker.py` packs one that speaks the protocol itself, and `mftiko-conformance -plane td` checks it. The same works for an MD worker written without `mftik.md`.
