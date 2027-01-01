//! The Rust standard conformance source (mftiko PROTOCOL §13), on `mftik-md`:
//! a made-up market, so the check needs no venue and no network. CI runs it
//! under `mftiko-conformance -plane md` on every pull request.
//!
//! It serves `trade`, `bestquote`, and `orderbook_delta` of any instrument that
//! has a `price_tick`. Every `lose_every` updates it drops one on purpose, to
//! go through what a real source has to: notice the hole, lose the book, and
//! start over from a snapshot.
//!
//! `params`, all optional: `{"every_ms": 20, "lose_every": 50}`. 0 loses none.
//!
//! SIGUSR1 drops the connection, for the `reconnect` check.

mod market;

use std::collections::HashMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mftik_md::event::feed_event::Event;
use mftik_md::event::{BestQuote, Meta, Trade};
use mftik_md::{Config, Feed, Init, Link, Source, TOPIC_BOOK};
use serde::Deserialize;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::Notify;
use tokio::time::{MissedTickBehavior, interval};

use crate::market::{Market, Update};

fn main() {
    mftik_md::run(Config::new("md-conform", env!("CARGO_PKG_VERSION")), open)
}

#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Params {
    every_ms: u64,
    lose_every: u64,
}

impl Default for Params {
    fn default() -> Self {
        Self {
            every_ms: 20,
            lose_every: 50,
        }
    }
}

struct Conform {
    params: Params,
    drop: Arc<Notify>,
}

fn open(init: Init) -> Result<Conform, String> {
    let params: Params = match init.params.as_slice() {
        [] => Params::default(),
        raw => serde_json::from_slice(raw).map_err(|err| format!("params: {err}"))?,
    };
    if params.every_ms == 0 {
        return Err("params: every_ms is 0".into());
    }
    let drop = Arc::new(Notify::new());
    let mut usr1 = signal(SignalKind::user_defined1()).map_err(|err| format!("SIGUSR1: {err}"))?;
    let notify = Arc::clone(&drop);
    tokio::spawn(async move {
        while usr1.recv().await.is_some() {
            notify.notify_waiters();
        }
    });
    Ok(Conform { params, drop })
}

impl Source for Conform {
    fn accept(&self, feed: &Feed) -> Result<(), String> {
        if !matches!(feed.topic.as_str(), "trade" | "bestquote" | TOPIC_BOOK) {
            return Err("only trade, bestquote, and orderbook_delta".into());
        }
        if feed.info.price_tick() <= 0.0 {
            return Err("no price_tick".into());
        }
        Ok(())
    }

    async fn connect(&self, link: &mut Link) -> Result<(), String> {
        link.up();
        let mut venue = Venue {
            lose_every: self.params.lose_every,
            markets: HashMap::new(),
        };
        venue.sync(link);
        let mut clock = interval(Duration::from_millis(self.params.every_ms));
        clock.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = clock.tick() => venue.step(link),
                () = link.changed() => venue.sync(link),
                () = self.drop.notified() => return Err("dropped by SIGUSR1".into()),
            }
        }
    }
}

/// One instrument and the feeds of it that are asked for.
struct Listed {
    market: Market,
    feeds: Vec<Feed>,
    /// The last update the published book has in it. `None` needs a snapshot.
    book: Option<u64>,
}

struct Venue {
    lose_every: u64,
    markets: HashMap<String, Listed>,
}

impl Venue {
    /// Makes the subscriptions what the link asks for now.
    fn sync(&mut self, link: &Link) {
        let mut wanted: HashMap<String, Vec<Feed>> = HashMap::new();
        for feed in link.feeds() {
            link.subscribed(&feed);
            let ticker = feed.ticker.to_string();
            wanted.entry(ticker).or_default().push(feed);
        }
        self.markets.retain(|ticker, _| wanted.contains_key(ticker));
        for (ticker, feeds) in wanted {
            let listed = self.markets.entry(ticker).or_insert_with_key(|ticker| {
                let mut seed = DefaultHasher::new();
                (ticker, link.epoch()).hash(&mut seed);
                Listed {
                    market: Market::new(feeds[0].info.price_tick(), seed.finish()),
                    feeds: Vec::new(),
                    book: None,
                }
            });
            listed.feeds = feeds;
        }
    }

    fn step(&mut self, link: &Link) {
        let at = now_ns();
        for listed in self.markets.values_mut() {
            let update = listed.market.step();
            let lost = self.lose_every > 0 && update.id.is_multiple_of(self.lose_every);
            let deal = listed.market.deal();
            let (bid, ask) = listed.market.best();
            for feed in &listed.feeds {
                match feed.topic.as_str() {
                    "trade" => {
                        if let Some(deal) = &deal {
                            let trade = Trade {
                                meta: Some(Meta { exch_ts_ns: at }),
                                trade_id: deal.id.to_string(),
                                price: deal.price,
                                qty: deal.qty,
                                side: deal.side.into(),
                            };
                            link.send(feed, Event::Trade(trade));
                        }
                    }
                    "bestquote" => {
                        let quote = BestQuote {
                            meta: Some(Meta { exch_ts_ns: at }),
                            bid: bid.price,
                            bid_qty: bid.size,
                            ask: ask.price,
                            ask_qty: ask.size,
                        };
                        link.send(feed, Event::BestQuote(quote));
                    }
                    _ if lost => {}
                    _ => listed.book = book(link, feed, &listed.market, listed.book, &update, at),
                }
            }
        }
    }
}

/// Publishes what `update` does to a book that is at `last`, and returns where
/// the book is then.
fn book(
    link: &Link,
    feed: &Feed,
    market: &Market,
    last: Option<u64>,
    update: &Update,
    at: i64,
) -> Option<u64> {
    match last {
        Some(last) if update.id == last + 1 => link
            .apply_book(feed, &update.bids, &update.asks, at)
            .ok()
            .map(|_| update.id),
        // An update is missing. The snapshot is there one step later, as a
        // venue's answer would be.
        Some(_) => {
            link.lose_book(feed);
            None
        }
        None => {
            let whole = market.snapshot();
            link.reset_book(feed, &whole.bids, &whole.asks, at)
                .ok()
                .map(|_| whole.id)
        }
    }
}

fn now_ns() -> i64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    since.map_or(0, |since| since.as_nanos() as i64)
}
