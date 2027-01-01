# Market data of your own

A strategy's market data comes from the platform's built-in workers, or from a program of yours that the session names under `sources`. That program is an MD worker (mftiko PROTOCOL §13, mftiko v0.9.0 or later). Use it for a venue or an encoding the platform does not have. `mftik-md` is the library for writing one. You write a `Source`: which feeds it can serve, and one connection to the venue. The library does the rest of §13: the control socket, NATS, the instrument rows, `conn_epoch` and `seq`, the envelope, tapes, books, and the answers to `md.view`.

The strategy does not change. Its hooks, its local book, and `tape` are the same whichever program publishes the feed.

`mftik-md` comes with SDK 2.2.0. Like `mftik-rt`, it is a git dependency and needs the toolchain in [Install and run](install.md):

```bash
cargo add --git https://github.com/lynxlinkage/mftik --tag v2.2.0 mftik-md
```

Two examples are in this repository. [`md_conform`](../../examples/rust/md_conform) is a made-up market that needs no venue, and CI checks it against the whole contract. [`mexc_md`](../../examples/rust/mexc_md) is a real venue: a websocket, REST snapshots, and protobuf.

## A source

```rust no_run
use mftik_md::event::feed_event::Event;
use mftik_md::event::{Meta, Trade};
use mftik_md::{Config, Feed, Init, Link, Side, Source};

struct Mine {
    url: String,
}

impl Source for Mine {
    fn accept(&self, feed: &Feed) -> Result<(), String> {
        match feed.topic.as_str() {
            "trade" => Ok(()),
            _ => Err("only trade".into()),
        }
    }

    async fn connect(&self, link: &mut Link) -> Result<(), String> {
        // Dial self.url here. Once the venue has answered:
        link.up();
        for feed in link.feeds() {
            // Subscribe to feed.info.exch_ticker. When the venue says yes:
            link.subscribed(&feed);
            link.send(
                &feed,
                Event::Trade(Trade {
                    meta: Some(Meta { exch_ts_ns: 0 }),
                    trade_id: "1".into(),
                    price: 100.0,
                    qty: 0.5,
                    side: Side::Buy.into(),
                }),
            );
        }
        Err(format!("{} closed the connection", self.url))
    }
}

fn main() {
    let config = Config::new("my-md", env!("CARGO_PKG_VERSION"));
    mftik_md::run(config, |init: Init| {
        let url = String::from_utf8(init.params).map_err(|_| "params are not UTF-8")?;
        Ok(Mine { url })
    })
}
```

`run` does not return. It calls the closure once, with what the session declared: `instance` is the MD instance, and `params` is the JSON object of the `sources` entry as bytes, empty when there is none. An error fails the worker's Init and is shown to the trader.

**`params` is in the clear.** The platform stores it, shows it, and keeps it in the session's record. An API key in it should only be able to read market data. Do not put it in an error or a log line. `Init`'s `Debug` leaves it out.

`accept` says whether the source can serve a feed, from its `topic` and the instrument's `info`. The platform ends every session that asked for a feed that gets an error. So return one for a topic the venue does not have, and never because the venue is not connected yet. It is asked once, when the feed comes onto the list or its `exch_ticker` changes.

`connect` is one connection to the venue. Dial, call `up` once the venue has answered, serve `feeds`, and return when the connection is gone. It is called again with the next `conn_epoch`: at once after a connection that came up, otherwise after 1 second, doubling up to 30. The error is logged. A panic ends the worker.

A worker has one connection at a time. A venue that closes connections after a day leaves a short gap. The future runs on a current-thread runtime that also serves NATS, so it must not block. Put heavy decoding on a thread of its own. Beat has its own thread and goes on either way.

## Subscriptions

`feeds` is the list to serve now: on the platform's list, accepted, and tradable. `changed` waits until that list may be different. It is cancel safe, so it belongs in the `select!` that reads the venue. Compare the list with what is subscribed, and make up the difference.

Say what became of each subscription:

| Call | When | What the platform does |
| --- | --- | --- |
| `subscribed` | The venue accepted the subscription | A session that waits for the feed can start |
| `waiting` | Not yet, and why | A session goes on waiting, up to its `deps_timeout_s`. One that runs goes on |
| `refuse` | Never, and why | Every session that asked for the feed ends |

Use `waiting` whenever trying again could work: a rate limit, a venue in maintenance, an answer that does not say why. `refuse` is `accept` for something only the venue knows, such as a symbol it has dropped.

A `Link` can be cloned for a task of its own. Once `connect` has returned, no clone publishes.

## Events

`send` publishes one event of `md.v1`. It returns `false` when the connection does not serve the feed any more. Quantities are contracts times `contract_size`. `exch_ts_ns` is the venue's time, 0 when it sends none. Leave an optional field the venue did not send at `None`. Do not use 0 or NaN for it. The library adds the UID, the sequence number, and the envelope.

## Books

A feed of `orderbook_delta` does not go through `send`. `reset_book` publishes a whole book. It comes first on every connection, after every loss, and after a halt. `apply_book` publishes what changed: a level with its new size, and a size of 0 deletes it. Both return the best prices after the update.

```rust
use mftik_md::{BookError, Feed, Level, Link};

/// An increment as the venue sends it: each one has the number after the last.
struct Update {
    id: u64,
    bids: Vec<Level>,
    asks: Vec<Level>,
}

/// Returns the number the book is at, or `None` when it needs a snapshot.
fn apply(link: &Link, feed: &Feed, last: u64, update: &Update) -> Option<u64> {
    if update.id != last + 1 {
        link.lose_book(feed);
        return None;
    }
    match link.apply_book(feed, &update.bids, &update.asks, 0) {
        Ok(_) => Some(update.id),
        Err(BookError::NotServed) => Some(update.id), // the feed is being dropped
        Err(_) => None,
    }
}
```

When an update is missing, call `lose_book`, get a snapshot from the venue, and call `reset_book`. Until then the platform answers a strategy that asks for the book with `not_synced`, which is better than a wrong book.

| `BookError` | Meaning |
| --- | --- |
| `NotServed` | The connection does not serve the feed: it left the list, its instrument is halted, or the connection is gone |
| `NotSynced` | There was no `reset_book` since the connection came up, the last loss, or the last halt |
| `Crossed` | The best bid would be at or above the best ask, so an update was missed. The book is dropped |
| `NoTick` | The instrument has no usable `price_tick` |

After any of them but `NotServed` the book needs a `reset_book`. Levels are told apart by `price_tick`, so 99.99 and 99.99000000000001 are one level.

`mexc_md`'s `src/depth.rs` has the whole of it for a venue whose snapshots come over REST, behind the stream.

## Tapes

The library answers `tape` for `trade`, `aggtrade`, and `liquidation`. It keeps 10 minutes or 100,000 events of each feed, and 256 MiB for the whole worker. `Config.tape` changes the limits. Past the budget, the oldest events go first, whichever feed they are of.

## Check it

`mftiko-conformance -plane md` runs the worker against the contract. It stands in for the platform, and the market data is the source's own. `scripts/install-mftiko-conformance` in this repository installs the version this SDK was checked with. Linux only.

```bash
cargo build -p mftik-md-conform
mftiko-conformance -plane md \
  -feeds trade.BinanceUM_Perp_BTCUSDT,orderbook_delta.BinanceUM_Perp_BTCUSDT \
  -disrupt 'kill -USR1 $WORKER_PID' \
  -- target/debug/md_conform
```

`-feeds` names feeds of your venue that are busy enough to publish within 30 seconds. `-params` is the JSON object for `Init.params`. `-disrupt` is a shell command that breaks the connection to the venue; both examples drop it on SIGUSR1. Without it the `reconnect` check is skipped, and the tool still exits 0. All 19 checks should say `pass`.

`Feed::new` makes a `Feed` for a unit test of `accept`.

## Pack and declare it

Build for linux x86_64, as for a strategy ([Pack and deploy](pack.md)), and give the kind:

```bash
cargo build --release -p mftik-md-conform
mftiko-pack -kind md.conn -bin target/release/md_conform -name md_conform -repo registry.example/acme/md_conform
```

The session names the image under `sources`, and each feed that comes from it says so:

```yaml
sources:
  - name: made-up
    repository: registry.example/acme/md_conform
    ref: sha256:0000000000000000000000000000000000000000000000000000000000000000
    params: {every_ms: 100}
feeds:
  - feed: orderbook_delta.BinanceUM_Perp_BTCUSDT
    md_instance: md-1
    source: made-up
```

The MD instance has to allow declared sources, and the platform's symbol service has to list the instrument. A feed of an instrument it does not list is refused with `not listed`.

## Trading accounts

There is no library for a TD worker, the program that trades an account (mftiko PROTOCOL §14). `mftiko-pack -kind td.account -bin` packs one that speaks the protocol itself, and `mftiko-conformance -plane td` checks it.
