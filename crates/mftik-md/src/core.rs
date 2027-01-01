//! The worker's state, without IO: the agent's list, SYM's rows, the
//! connection number, `seq`, tapes, books, and the Report (PROTOCOL
//! §13.4–§13.7). Time comes in as `now_ns`; messages and Reports go out
//! through [`Core::take_out`], in the order they have to be sent.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::Arc;

use bytes::Bytes;
use mftik_core::book::{Level, OrderBook, tick};
use mftik_core::symbol::{Info, UniversalTicker};
use mftik_proto::wire::mftiko::common::v1::Version;
use mftik_proto::wire::mftiko::md::v1::{
    self as md, BookSnapshot, FeedEvent, Meta, OrderBookDelta, ViewRequest, feed_event,
};
use mftik_proto::wire::mftiko::mdctl::v1::{ConnState, Desired, FeedState, FeedStatus, Report};
use prost::Message;

use crate::tape::{Tape, TapeLimits, Usage};
use crate::wire::{RawViewReply, envelope, view_error};

/// The one book topic.
pub const TOPIC_BOOK: &str = "orderbook_delta";

/// Most levels of one side in a `BookSnapshot`: two full sides are well under
/// NATS's 1 MiB.
const SNAPSHOT_LEVELS: usize = 5000;

fn tape_topic(topic: &str) -> bool {
    matches!(topic, "trade" | "aggtrade" | "liquidation")
}

/// One feed a [`crate::Source`] is asked to serve: `topic.UniversalTicker`.
#[derive(Clone, Debug)]
pub struct Feed {
    pub topic: String,
    pub ticker: UniversalTicker,
    /// SYM's row: the venue's own spelling, the filters, the UID.
    pub info: Arc<Info>,
    key: String,
}

impl Feed {
    /// A feed of `topic` on the instrument of `info`. [`crate::run`] makes the
    /// ones a source gets; this is for a test of [`crate::Source::accept`].
    pub fn new(topic: impl Into<String>, info: Info) -> Self {
        let topic = topic.into();
        Self {
            key: format!("{topic}.{}", info.ticker),
            topic,
            ticker: info.ticker.clone(),
            info: Arc::new(info),
        }
    }

    /// The feed as the platform writes it.
    pub fn key(&self) -> &str {
        &self.key
    }
}

/// Why a book was not published.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BookError {
    /// This connection does not serve the feed: it left the list, its
    /// instrument is not tradable, or the connection is gone.
    NotServed,
    /// There has been no reset since the connection came up, the last loss,
    /// or the last halt.
    NotSynced,
    /// The update would leave the best bid at or above the best ask, so one
    /// was missed. Nothing was published, and the book is dropped.
    Crossed,
    /// SYM has no usable `price_tick` for the instrument.
    NoTick,
}

impl fmt::Display for BookError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::NotServed => "the feed is not served on this connection",
            Self::NotSynced => "the book is not in sync",
            Self::Crossed => "the book is crossed",
            Self::NoTick => "the instrument has no price tick",
        })
    }
}

impl std::error::Error for BookError {}

/// The best prices of a book after an update, as the venue wrote them.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Top {
    pub bid: Option<f64>,
    pub ask: Option<f64>,
}

/// Something to send.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Out {
    Publish { subject: String, payload: Bytes },
    Report(Report),
}

/// SYM's last answer for one ticker.
#[derive(Default)]
struct Row {
    /// `None` with `known`: not listed.
    info: Option<Arc<Info>>,
    known: bool,
    fresh: bool,
}

struct Entry {
    feed: Feed,
    refused: Option<String>,
    /// Why the source has not subscribed it, when the source said.
    waiting: Option<String>,
    subscribed: bool,
    /// The `md.view` responder is in place.
    viewed: bool,
    tape: Option<Tape>,
    book: Option<Book>,
    last: (u64, u64),
}

impl Entry {
    fn serves(&self) -> bool {
        self.refused.is_none() && self.feed.info.is_tradable()
    }

    fn lose(&mut self, now_ns: i64) {
        self.book = None;
        if std::mem::take(&mut self.subscribed)
            && let Some(tape) = &mut self.tape
        {
            tape.down(now_ns);
        }
    }
}

/// Price and quantity by tick. The price is kept as it came.
type Side = BTreeMap<i64, (f64, f64)>;

#[derive(Default)]
struct Book {
    bids: Side,
    asks: Side,
    at: (u64, u64),
    md_ts_ns: i64,
    exch_ts_ns: i64,
}

impl Book {
    fn apply(&mut self, tick_size: f64, bids: &[Level], asks: &[Level]) {
        for (side, levels) in [(&mut self.bids, bids), (&mut self.asks, asks)] {
            for level in levels {
                let at = tick(level.price, tick_size);
                if level.size == 0.0 {
                    side.remove(&at);
                } else {
                    side.insert(at, (level.price, level.size));
                }
            }
        }
    }

    fn crossed(&self) -> bool {
        match (self.bids.last_key_value(), self.asks.first_key_value()) {
            (Some((bid, _)), Some((ask, _))) => bid >= ask,
            _ => false,
        }
    }

    /// Both sides, best first.
    fn levels(&self, most: usize) -> (Vec<md::Level>, Vec<md::Level>) {
        let level = |&(price, qty): &(f64, f64)| md::Level { price, qty };
        (
            self.bids.values().rev().take(most).map(level).collect(),
            self.asks.values().take(most).map(level).collect(),
        )
    }
}

fn wire_levels(levels: &[Level]) -> Vec<md::Level> {
    levels
        .iter()
        .map(|l| md::Level {
            price: l.price,
            qty: l.size,
        })
        .collect()
}

pub(crate) struct Core {
    feed_prefix: String,
    limits: TapeLimits,
    usage: Usage,
    version: Option<Version>,
    names: Vec<String>,
    rows: HashMap<String, Row>,
    entries: HashMap<String, Entry>,
    /// The last `seq` of each feed on the live connection. A feed that leaves
    /// the list and returns goes on counting (§13.5).
    seqs: HashMap<String, u64>,
    /// The newest conn_epoch a connection came up with.
    used: u64,
    dialing: Option<u64>,
    live: Option<u64>,
    bus_up: Option<bool>,
    /// Reports are held until Run, and stop with it (§5.3).
    reporting: bool,
    last_report: Option<Report>,
    /// Something a Report says may have changed. Events do not set it.
    dirty: bool,
    /// Grows when [`Core::feeds`] may have changed.
    changes: u64,
    out: Vec<Out>,
}

impl Core {
    pub fn new(feed_prefix: String, conn_epoch: u64, limits: TapeLimits) -> Self {
        Self {
            feed_prefix,
            limits,
            usage: Usage::default(),
            version: None,
            names: Vec::new(),
            rows: HashMap::new(),
            entries: HashMap::new(),
            seqs: HashMap::new(),
            used: conn_epoch,
            dialing: None,
            live: None,
            bus_up: None,
            reporting: false,
            last_report: None,
            dirty: true,
            changes: 0,
            out: Vec::new(),
        }
    }

    /// What has to be sent after the calls made so far. A Report is there only
    /// when something in it changed.
    pub fn take_out(&mut self) -> Vec<Out> {
        if self.reporting && std::mem::take(&mut self.dirty) {
            let report = self.report();
            if self.last_report.as_ref() != Some(&report) {
                self.last_report = Some(report.clone());
                self.out.push(Out::Report(report));
            }
        }
        std::mem::take(&mut self.out)
    }

    pub fn set_reporting(&mut self, on: bool) {
        (self.reporting, self.dirty) = (on, true);
    }

    pub fn set_bus(&mut self, up: bool) {
        (self.bus_up, self.dirty) = (Some(up), true);
    }

    pub fn changes(&self) -> u64 {
        self.changes
    }

    // ---------- the list and SYM ----------

    /// The agent's whole list. An older one is ignored.
    pub fn want(&mut self, desired: Desired) {
        self.dirty = true;
        let version = desired.version.unwrap_or_default();
        if let Some(old) = &self.version
            && (version.epoch, version.seq) <= (old.epoch, old.seq)
        {
            return;
        }
        self.version = Some(version);
        let mut names: Vec<String> = desired.atoms.into_iter().flat_map(|a| a.feeds).collect();
        names.sort();
        names.dedup();
        self.names = names;
        let names = &self.names;
        let before = self.entries.len();
        self.entries
            .retain(|key, _| names.binary_search(key).is_ok());
        self.changes += u64::from(self.entries.len() != before);
        self.rows.retain(|ticker, _| {
            names
                .iter()
                .any(|n| n.split_once('.').is_some_and(|(_, t)| t == ticker))
        });
    }

    /// Tickers SYM has to be asked about, each once. They count as fresh from
    /// here on, so that a change during the question asks again.
    pub fn take_stale(&mut self) -> Vec<String> {
        let mut need = Vec::new();
        for name in &self.names {
            let Some((_, ticker)) = name.split_once('.') else {
                continue;
            };
            let row = self.rows.entry(ticker.to_owned()).or_default();
            if !std::mem::replace(&mut row.fresh, true) {
                need.push(ticker.to_owned());
            }
        }
        need
    }

    /// SYM changed a table: `venue.category`, or everything when it is `None`.
    pub fn mark_stale(&mut self, table: Option<(&str, &str)>) {
        for (ticker, row) in &mut self.rows {
            if table
                .is_none_or(|(venue, category)| ticker.starts_with(&format!("{venue}_{category}_")))
            {
                row.fresh = false;
            }
        }
    }

    /// SYM did not answer: the last answer stands, and it is asked again.
    pub fn sym_failed(&mut self, ticker: &str) {
        if let Some(row) = self.rows.get_mut(ticker) {
            row.fresh = false;
        }
    }

    /// SYM's answer. `None` is an instrument it does not list.
    pub fn set_row(&mut self, ticker: &str, info: Option<Info>, now_ns: i64) {
        self.dirty = true;
        let Some(row) = self.rows.get_mut(ticker) else {
            return;
        };
        row.known = true;
        if row.info.as_deref() == info.as_ref() && info.is_some() {
            return;
        }
        row.info = info.map(Arc::new);
        let info = row.info.clone();
        self.changes += 1;
        self.entries.retain(|_, entry| {
            if entry.feed.ticker.to_string() != ticker {
                return true;
            }
            let Some(info) = &info else {
                return false;
            };
            if info.exch_ticker != entry.feed.info.exch_ticker {
                return false; // another instrument to the venue: ask the source again
            }
            entry.feed.info = Arc::clone(info);
            if !info.is_tradable() {
                entry.lose(now_ns);
            }
            true
        });
    }

    /// Feeds the source has not been asked about.
    pub fn unasked(&self) -> Vec<Feed> {
        self.names
            .iter()
            .filter(|name| !self.entries.contains_key(*name))
            .filter_map(|name| {
                let (topic, ticker) = name.split_once('.')?;
                let info = self.rows.get(ticker)?.info.as_ref()?;
                (!topic.is_empty()).then(|| Feed {
                    topic: topic.to_owned(),
                    ticker: info.ticker.clone(),
                    info: Arc::clone(info),
                    key: name.clone(),
                })
            })
            .collect()
    }

    /// The source's answer for one of them.
    pub fn admit(&mut self, feed: Feed, verdict: Result<(), String>) {
        self.dirty = true;
        if self.names.binary_search(&feed.key).is_err() {
            return; // it left the list meanwhile
        }
        let refused = verdict.err().map(non_empty);
        let tape = (refused.is_none() && tape_topic(&feed.topic))
            .then(|| Tape::new(self.limits, self.usage.clone()));
        self.changes += 1;
        self.entries.insert(
            feed.key.clone(),
            Entry {
                feed,
                refused,
                waiting: None,
                subscribed: false,
                viewed: false,
                tape,
                book: None,
                last: (0, 0),
            },
        );
    }

    /// Feeds that need an `md.view` responder.
    pub fn viewable(&self) -> Vec<String> {
        let served = self.entries.values().filter(|e| e.refused.is_none());
        served.map(|e| e.feed.key.clone()).collect()
    }

    pub fn set_viewed(&mut self, key: &str) {
        self.dirty = true;
        if let Some(entry) = self.entries.get_mut(key) {
            entry.viewed = true;
        }
    }

    /// Accepted feeds whose instrument is tradable, sorted by key.
    pub fn feeds(&self) -> Vec<Feed> {
        let served = self.entries.values().filter(|e| e.serves());
        let mut out: Vec<Feed> = served.map(|e| e.feed.clone()).collect();
        out.sort_by(|a, b| a.key.cmp(&b.key));
        out
    }

    // ---------- the connection ----------

    /// The next conn_epoch. The caller sends the Report that announces it
    /// before it dials (§13.4). One that never comes up gives it back.
    pub fn dial(&mut self) -> u64 {
        self.dirty = true;
        let epoch = self.used + 1;
        self.dialing = Some(epoch);
        epoch
    }

    pub fn up(&mut self, epoch: u64) {
        self.dirty = true;
        if self.dialing != Some(epoch) {
            return;
        }
        self.dialing = None;
        self.live = Some(epoch);
        self.used = epoch;
        self.seqs.clear();
    }

    /// The connection is gone, or never came up. Says whether it had been up.
    pub fn down(&mut self, epoch: u64, now_ns: i64) -> bool {
        self.dirty = true;
        if self.dialing == Some(epoch) {
            self.dialing = None;
        }
        if self.live != Some(epoch) {
            return false;
        }
        self.live = None;
        for entry in self.entries.values_mut() {
            entry.waiting = None;
            entry.lose(now_ns);
        }
        true
    }

    /// The entry of a feed this connection may act on.
    fn on(&mut self, epoch: u64, key: &str) -> Option<&mut Entry> {
        if self.live != Some(epoch) {
            return None;
        }
        self.entries.get_mut(key).filter(|e| e.serves())
    }

    pub fn subscribed(&mut self, epoch: u64, key: &str, now_ns: i64) {
        self.dirty = true;
        if let Some(entry) = self.on(epoch, key) {
            entry.subscribed = true;
            entry.waiting = None;
            if let Some(tape) = &mut entry.tape {
                tape.up(now_ns);
            }
        }
    }

    pub fn waiting(&mut self, epoch: u64, key: &str, reason: String, now_ns: i64) {
        self.dirty = true;
        if let Some(entry) = self.on(epoch, key) {
            entry.lose(now_ns);
            entry.waiting = Some(non_empty(reason));
        }
    }

    pub fn refuse(&mut self, epoch: u64, key: &str, reason: String) {
        self.dirty = true;
        if let Some(entry) = self.on(epoch, key) {
            entry.refused = Some(non_empty(reason));
            (entry.subscribed, entry.tape, entry.book) = (false, None, None);
            self.changes += 1;
        }
    }

    // ---------- events ----------

    /// Publishes one event. `None` when the connection does not serve the
    /// feed; otherwise its cursor.
    pub fn send(
        &mut self,
        epoch: u64,
        key: &str,
        event: feed_event::Event,
        now_ns: i64,
    ) -> Option<(u64, u64)> {
        let uid = self.on(epoch, key)?.feed.info.uid;
        let payload: Bytes = FeedEvent {
            uid,
            event: Some(event),
        }
        .encode_to_vec()
        .into();
        let seq = match self.seqs.get_mut(key) {
            Some(seq) => {
                *seq += 1;
                *seq
            }
            None => *self.seqs.entry(key.to_owned()).or_insert(1),
        };
        let at = (epoch, seq);
        let entry = self.entries.get_mut(key)?;
        entry.last = at;
        if let Some(tape) = &mut entry.tape {
            tape.up(now_ns);
            tape.push(at, now_ns, payload.clone());
            self.trim_tapes();
        }
        self.out.push(Out::Publish {
            subject: format!("{}.{key}", self.feed_prefix),
            payload: envelope(now_ns, at.0, at.1, &payload),
        });
        Some(at)
    }

    /// Over the budget, the oldest events of all tapes go first, whichever feed
    /// they are of.
    fn trim_tapes(&mut self) {
        while self.usage.bytes() > self.limits.budget_bytes {
            let tapes = self.entries.values_mut().filter_map(|e| e.tape.as_mut());
            let oldest = tapes.filter(|t| t.oldest_ns().is_some());
            let Some(tape) = oldest.min_by_key(|t| t.oldest_ns()) else {
                return;
            };
            tape.drop_oldest();
        }
    }

    /// Publishes a whole book with `reset` set. Levels of size 0 are skipped.
    pub fn reset_book(
        &mut self,
        epoch: u64,
        key: &str,
        bids: &[Level],
        asks: &[Level],
        exch_ts_ns: i64,
        now_ns: i64,
    ) -> Result<Top, BookError> {
        let entry = self.on(epoch, key).ok_or(BookError::NotServed)?;
        let tick_size = book_tick(&entry.feed.info)?;
        entry.book = None;
        let mut book = Book::default();
        book.apply(tick_size, bids, asks);
        if book.crossed() {
            return Err(BookError::Crossed);
        }
        let (bids, asks) = book.levels(usize::MAX);
        self.publish_book(epoch, key, book, (bids, asks, true), exch_ts_ns, now_ns)
    }

    /// Publishes one increment as it came. Size 0 deletes the level.
    pub fn apply_book(
        &mut self,
        epoch: u64,
        key: &str,
        bids: &[Level],
        asks: &[Level],
        exch_ts_ns: i64,
        now_ns: i64,
    ) -> Result<Top, BookError> {
        let entry = self.on(epoch, key).ok_or(BookError::NotServed)?;
        let tick_size = book_tick(&entry.feed.info)?;
        let mut book = entry.book.take().ok_or(BookError::NotSynced)?;
        book.apply(tick_size, bids, asks);
        if book.crossed() {
            return Err(BookError::Crossed);
        }
        let levels = (wire_levels(bids), wire_levels(asks), false);
        self.publish_book(epoch, key, book, levels, exch_ts_ns, now_ns)
    }

    fn publish_book(
        &mut self,
        epoch: u64,
        key: &str,
        mut book: Book,
        (bids, asks, reset): (Vec<md::Level>, Vec<md::Level>, bool),
        exch_ts_ns: i64,
        now_ns: i64,
    ) -> Result<Top, BookError> {
        let delta = OrderBookDelta {
            meta: Some(Meta { exch_ts_ns }),
            bids,
            asks,
            reset,
        };
        let event = feed_event::Event::OrderBookDelta(delta);
        book.at = self
            .send(epoch, key, event, now_ns)
            .ok_or(BookError::NotServed)?;
        (book.md_ts_ns, book.exch_ts_ns) = (now_ns, exch_ts_ns);
        let top = Top {
            bid: book.bids.last_key_value().map(|(_, level)| level.0),
            ask: book.asks.first_key_value().map(|(_, level)| level.0),
        };
        if let Some(entry) = self.entries.get_mut(key) {
            entry.book = Some(book);
        }
        Ok(top)
    }

    /// An update was missed: `md.view` answers `not_synced` until the next
    /// reset.
    pub fn lose_book(&mut self, epoch: u64, key: &str) {
        if let Some(entry) = self.on(epoch, key) {
            entry.book = None;
        }
    }

    // ---------- md.view and the Report ----------

    /// The reply to one `md.view` request, `None` when the feed is not held.
    pub fn view(&self, key: &str, request: &[u8]) -> Option<Bytes> {
        let entry = self.entries.get(key).filter(|e| e.refused.is_none())?;
        let reply = if let Some(tape) = &entry.tape {
            let Ok(request) = ViewRequest::decode(request) else {
                return Some(view_error("invalid"));
            };
            let head = match self.live {
                Some(epoch) => (epoch, self.seqs.get(key).copied().unwrap_or(0)),
                None => entry.last,
            };
            let Some(page) = tape.page(&request, head) else {
                return Some(view_error("invalid"));
            };
            RawViewReply {
                tape: Some(page),
                ..RawViewReply::default()
            }
        } else if entry.feed.topic == TOPIC_BOOK {
            let Some(book) = &entry.book else {
                return Some(view_error("not_synced"));
            };
            let (bids, asks) = book.levels(SNAPSHOT_LEVELS);
            RawViewReply {
                book: Some(BookSnapshot {
                    meta: Some(Meta {
                        exch_ts_ns: book.exch_ts_ns,
                    }),
                    bids,
                    asks,
                    conn_epoch: book.at.0,
                    seq: book.at.1,
                    md_ts_ns: book.md_ts_ns,
                    uid: entry.feed.info.uid,
                }),
                ..RawViewReply::default()
            }
        } else {
            return Some(view_error("unsupported"));
        };
        Some(reply.encode_to_vec().into())
    }

    fn report(&self) -> Report {
        let state = if self.live.is_some() {
            ConnState::Live
        } else if self.dialing.is_some() || self.used == 0 {
            ConnState::Connecting
        } else {
            ConnState::Down
        };
        let status = |name: &String| {
            let (state, reason) = self.status(name);
            FeedStatus {
                feed: name.clone(),
                state: state.into(),
                reason,
            }
        };
        Report {
            applied: self.version,
            conn_epoch: self.dialing.unwrap_or(self.used),
            state: state.into(),
            feeds: self.names.iter().map(status).collect(),
            bus_up: self.bus_up,
            ..Report::default()
        }
    }

    fn status(&self, name: &str) -> (FeedState, String) {
        let pending = |why: &str| (FeedState::Pending, why.to_owned());
        let rejected = |why: &str| (FeedState::Rejected, why.to_owned());
        let Some((_, ticker)) = name.split_once('.').filter(|(t, _)| !t.is_empty()) else {
            return rejected("bad feed");
        };
        let Some(row) = self.rows.get(ticker).filter(|row| row.known) else {
            return pending("sym has not answered");
        };
        let Some(info) = &row.info else {
            return rejected("not listed");
        };
        let Some(entry) = self.entries.get(name) else {
            return pending("new");
        };
        if let Some(why) = &entry.refused {
            return rejected(why);
        }
        if !info.is_tradable() {
            return pending(info.status.as_str());
        }
        if !entry.viewed {
            return pending("md.view is not served yet");
        }
        if self.live.is_none() {
            return pending("connecting");
        }
        if !entry.subscribed {
            return pending(entry.waiting.as_deref().unwrap_or("not subscribed yet"));
        }
        (FeedState::Subscribed, String::new())
    }
}

fn book_tick(info: &Info) -> Result<f64, BookError> {
    let tick_size = info.price_tick();
    match OrderBook::new(1, tick_size) {
        Ok(_) => Ok(tick_size),
        Err(_) => Err(BookError::NoTick),
    }
}

fn non_empty(reason: String) -> String {
    if reason.is_empty() {
        "refused".to_owned()
    } else {
        reason
    }
}

#[cfg(test)]
#[path = "core_tests.rs"]
mod tests;
