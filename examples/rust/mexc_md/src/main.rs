//! MEXC spot market data as an MD worker of its own (mftiko PROTOCOL §13),
//! written with `mftik-md`. A session declares it under `sources`; mftiko has
//! no MEXC adapter.
//!
//! It serves `trade`, `bestquote`, and `orderbook_delta` of `Mexc_Spot_*`.
//! `params`, all optional:
//!
//! ```json
//! {"speed": "10ms", "ws": "wss://wbs-api.mexc.com/ws", "rest": "https://api.mexc.com"}
//! ```
//!
//! SIGUSR1 drops the connection, so that `mftiko-conformance -disrupt` can
//! check a reconnect.

mod depth;
mod venue;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use mftik_md::{BookError, Category, Config, Feed, Init, Link, Source, TOPIC_BOOK, Top};
use prost::Message as _;
use serde::Deserialize;
use tokio::net::TcpStream;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::{Notify, mpsc};
use tokio::time::{Instant, interval_at, sleep, timeout};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

use crate::depth::{Depth, Snapshot, Step};
use crate::venue::{Ack, Push};

const DIAL: Duration = Duration::from_secs(10);
const REST: Duration = Duration::from_secs(5);
/// MEXC closes a connection without traffic after a minute.
const PING: Duration = Duration::from_secs(20);
/// Nothing at all for this long, not even a PONG: the connection is dead.
const SILENCE: Duration = Duration::from_secs(50);
/// MEXC closes every connection after 24 hours. Going first picks the moment.
const LIFETIME: Duration = Duration::from_secs(23 * 3600);
/// The venue's limit for one connection.
const MAX_CHANNELS: usize = 30;
/// Between two tries for a snapshot: the REST side needs time to catch up.
const SNAPSHOT_RETRY: Duration = Duration::from_millis(250);

fn main() {
    mftik_md::run(Config::new("mexc-md", env!("CARGO_PKG_VERSION")), open)
}

#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Params {
    /// How often the venue sends: `10ms` or `100ms`.
    speed: String,
    ws: String,
    rest: String,
}

impl Default for Params {
    fn default() -> Self {
        Self {
            speed: "10ms".into(),
            ws: "wss://wbs-api.mexc.com/ws".into(),
            rest: "https://api.mexc.com".into(),
        }
    }
}

struct Mexc {
    params: Params,
    http: reqwest::Client,
    drop: Arc<Notify>,
}

fn open(init: Init) -> Result<Mexc, String> {
    let params: Params = match init.params.as_slice() {
        [] => Params::default(),
        raw => serde_json::from_slice(raw).map_err(|err| format!("params: {err}"))?,
    };
    if !matches!(params.speed.as_str(), "10ms" | "100ms") {
        return Err(format!(
            "params: speed {:?}: want 10ms or 100ms",
            params.speed
        ));
    }
    // One provider and one set of roots for both the websocket and REST: the
    // artifact does not count on the host's certificates.
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let _ = provider.clone().install_default();
    let roots = rustls::RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let tls = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
        .with_safe_default_protocol_versions()
        .map_err(|err| format!("tls: {err}"))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    let http = reqwest::Client::builder()
        .tls_backend_preconfigured(tls)
        .timeout(REST)
        .build()
        .map_err(|err| format!("http client: {err}"))?;
    let drop = Arc::new(Notify::new());
    let mut usr1 = signal(SignalKind::user_defined1()).map_err(|err| format!("SIGUSR1: {err}"))?;
    let notify = Arc::clone(&drop);
    tokio::spawn(async move {
        while usr1.recv().await.is_some() {
            notify.notify_waiters();
        }
    });
    Ok(Mexc { params, http, drop })
}

impl Source for Mexc {
    fn accept(&self, feed: &Feed) -> Result<(), String> {
        if feed.ticker.venue != "Mexc" || feed.ticker.category != Category::Spot {
            return Err("only Mexc_Spot instruments".into());
        }
        match venue::channel(&feed.topic, &self.params.speed, "") {
            Some(_) => Ok(()),
            None => Err("only trade, bestquote, and orderbook_delta".into()),
        }
    }

    async fn connect(&self, link: &mut Link) -> Result<(), String> {
        // The venue closes a connection without subscriptions after 30 s.
        while link.feeds().is_empty() {
            link.changed().await;
        }
        let (ws, _) = timeout(DIAL, connect_async(&self.params.ws))
            .await
            .map_err(|_| "dial: timeout")?
            .map_err(|err| format!("dial: {err}"))?;
        link.up();
        let (snapshots, mut arrived) = mpsc::unbounded_channel();
        let mut conn = Conn {
            mexc: self,
            ws,
            subs: HashMap::new(),
            next_id: 1,
            snapshots,
        };
        conn.sync(link).await?;
        let mut ping = interval_at(Instant::now() + PING, PING);
        let mut heard = Instant::now();
        let end = Instant::now() + LIFETIME;
        loop {
            tokio::select! {
                message = conn.ws.next() => {
                    heard = Instant::now();
                    match message {
                        Some(Ok(Message::Binary(body))) => conn.push(link, &body),
                        Some(Ok(Message::Text(body))) => conn.answer(link, body.as_str()),
                        Some(Ok(Message::Close(frame))) => return Err(format!("closed: {frame:?}")),
                        Some(Ok(_)) => {}
                        Some(Err(err)) => return Err(err.to_string()),
                        None => return Err("closed".into()),
                    }
                }
                () = link.changed() => conn.sync(link).await?,
                Some((channel, snapshot)) = arrived.recv() => conn.snapshot(link, &channel, snapshot),
                _ = ping.tick() => {
                    if heard.elapsed() > SILENCE {
                        return Err(format!("nothing for {SILENCE:?}"));
                    }
                    conn.write(r#"{"method":"PING"}"#.into()).await?;
                    conn.retry().await?;
                }
                () = tokio::time::sleep_until(end) => return Err("23 hours old".into()),
                () = self.drop.notified() => return Err("dropped by SIGUSR1".into()),
            }
        }
    }
}

enum Asked {
    /// The request with this id has no answer yet.
    Waiting(u64),
    Yes,
    /// Refused. It is asked again with the next ping.
    No,
}

/// One channel, which is one feed.
struct Sub {
    feed: Feed,
    symbol: String,
    asked: Asked,
    /// The book topic's.
    depth: Option<Depth>,
}

type Arrived = (String, Option<Snapshot>);

struct Conn<'a> {
    mexc: &'a Mexc,
    ws: WebSocketStream<MaybeTlsStream<TcpStream>>,
    subs: HashMap<String, Sub>,
    next_id: u64,
    snapshots: mpsc::UnboundedSender<Arrived>,
}

impl Conn<'_> {
    async fn write(&mut self, text: String) -> Result<(), String> {
        let sent = timeout(DIAL, self.ws.send(Message::text(text))).await;
        sent.map_err(|_| "write: timeout")?
            .map_err(|err| format!("write: {err}"))
    }

    async fn ask(&mut self, method: &str, channel: &str) -> Result<u64, String> {
        let id = self.next_id;
        self.next_id += 1;
        let request = serde_json::json!({"id": id, "method": method, "params": [channel]});
        self.write(request.to_string()).await?;
        Ok(id)
    }

    /// Makes the subscriptions match the feeds to serve.
    async fn sync(&mut self, link: &Link) -> Result<(), String> {
        let mut want: HashMap<String, Feed> = HashMap::new();
        for feed in link.feeds() {
            let symbol = &feed.info.exch_ticker;
            match venue::channel(&feed.topic, &self.mexc.params.speed, symbol) {
                Some(channel) => drop(want.insert(channel, feed)),
                None => link.refuse(&feed, "unsupported topic"),
            }
        }
        let gone: Vec<String> = self.subs.keys().cloned().collect();
        for channel in gone.iter().filter(|c| !want.contains_key(*c)) {
            self.subs.remove(channel);
            self.ask("UNSUBSCRIPTION", channel).await?;
        }
        for (channel, feed) in want {
            if let Some(sub) = self.subs.get_mut(&channel) {
                // It can have left and come back between two looks, and then
                // the library waits to hear of it again.
                sub.feed = feed;
                if matches!(sub.asked, Asked::Yes) {
                    link.subscribed(&sub.feed);
                }
                continue;
            }
            if self.subs.len() == MAX_CHANNELS {
                link.refuse(&feed, format!("one worker serves {MAX_CHANNELS} feeds"));
                continue;
            }
            let id = self.ask("SUBSCRIPTION", &channel).await?;
            let sub = Sub {
                symbol: feed.info.exch_ticker.clone(),
                depth: (feed.topic == TOPIC_BOOK).then(Depth::default),
                asked: Asked::Waiting(id),
                feed,
            };
            self.subs.insert(channel, sub);
        }
        Ok(())
    }

    /// Asks again for what the venue refused. `Blocked!` does not say whether
    /// that is for good, so the feed waits instead of being rejected (§13.4).
    async fn retry(&mut self) -> Result<(), String> {
        let refused = self
            .subs
            .iter()
            .filter(|(_, s)| matches!(s.asked, Asked::No));
        let refused: Vec<String> = refused.map(|(c, _)| c.clone()).collect();
        for channel in refused {
            let id = self.ask("SUBSCRIPTION", &channel).await?;
            if let Some(sub) = self.subs.get_mut(&channel) {
                sub.asked = Asked::Waiting(id);
            }
        }
        Ok(())
    }

    fn answer(&mut self, link: &Link, body: &str) {
        let Ok(ack) = serde_json::from_str::<Ack>(body) else {
            link.log().warn("not an answer", body);
            return;
        };
        let asked = |s: &Sub| matches!(s.asked, Asked::Waiting(id) if id == ack.id);
        let Some((channel, sub)) = self.subs.iter_mut().find(|(_, s)| asked(s)) else {
            return; // a PONG, or an unsubscription
        };
        if ack.accepted(channel) {
            sub.asked = Asked::Yes;
            link.subscribed(&sub.feed);
        } else {
            sub.asked = Asked::No;
            link.log().warn("subscription refused", &ack.msg);
            link.waiting(&sub.feed, ack.msg.trim());
        }
    }

    fn push(&mut self, link: &Link, body: &[u8]) {
        let push = match Push::decode(body) {
            Ok(push) => push,
            Err(err) => return link.log().warn("push", &err.to_string()),
        };
        let Some(sub) = self.subs.get_mut(&push.channel) else {
            return; // unsubscribed meanwhile
        };
        if let Some(quote) = &push.quote {
            match venue::quote(quote, push.send_time) {
                Ok(event) => drop(link.send(&sub.feed, event)),
                Err(err) => link.log().warn("bookTicker", &err),
            }
        }
        for deal in push.deals.iter().flat_map(|d| &d.deals) {
            match venue::trade(deal) {
                Ok(event) => drop(link.send(&sub.feed, event)),
                Err(err) => link.log().warn("deal", &err),
            }
        }
        if let (Some(depth), Some(body)) = (&mut sub.depth, &push.depth) {
            let step = match venue::diff(body, push.send_time) {
                Ok(diff) => depth.on_diff(diff),
                Err(err) => {
                    link.log().warn("depth", &err);
                    depth.restart();
                    Step::Lost
                }
            };
            self.step(link, &push.channel, step);
        }
    }

    fn snapshot(&mut self, link: &Link, channel: &str, snapshot: Option<Snapshot>) {
        let depth = self.subs.get_mut(channel).and_then(|s| s.depth.as_mut());
        if let Some(step) = depth.map(|d| d.on_snapshot(snapshot)) {
            self.step(link, channel, step);
        }
    }

    /// Does what the depth asks for, until it asks for nothing more.
    fn step(&mut self, link: &Link, channel: &str, mut step: Step) {
        let Some(sub) = self.subs.get_mut(channel) else {
            return;
        };
        let (feed, Some(depth)) = (&sub.feed, &mut sub.depth) else {
            return;
        };
        loop {
            let done: Result<Top, BookError> = match step {
                Step::Nothing => return,
                Step::Fetch => break,
                Step::Lost => {
                    link.log()
                        .warn("depth", &format!("{channel}: an increment is missing"));
                    link.lose_book(feed);
                    break;
                }
                Step::Apply(d) => link.apply_book(feed, &d.bids, &d.asks, d.exch_ts_ns),
                Step::Reset(s) => link.reset_book(feed, &s.bids, &s.asks, s.exch_ts_ns),
            };
            step = match done {
                Ok(top) => depth.on_top(top),
                // It is about to be unsubscribed, or it comes back unsynced.
                Err(BookError::NotServed) => return,
                Err(BookError::NoTick) => return link.refuse(feed, "no price tick"),
                Err(err @ (BookError::NotSynced | BookError::Crossed)) => {
                    link.log().warn("depth", &format!("{channel}: {err}"));
                    depth.restart();
                    Step::Fetch
                }
            };
        }
        let url = format!("{}/api/v3/depth", self.mexc.params.rest);
        let url = format!("{url}?symbol={}&limit=5000", sub.symbol);
        let (http, log) = (self.mexc.http.clone(), link.log().clone());
        let (snapshots, channel) = (self.snapshots.clone(), channel.to_owned());
        tokio::spawn(async move {
            sleep(SNAPSHOT_RETRY).await;
            let got = fetch(&http, &url).await;
            if let Err(err) = &got {
                log.warn("snapshot", err);
            }
            let _ = snapshots.send((channel, got.ok()));
        });
    }
}

async fn fetch(http: &reqwest::Client, url: &str) -> Result<Snapshot, String> {
    let failed = |err: reqwest::Error| err.to_string();
    let response = http.get(url).send().await.map_err(failed)?;
    let response = response.error_for_status().map_err(failed)?;
    venue::snapshot(&response.bytes().await.map_err(failed)?)
}
