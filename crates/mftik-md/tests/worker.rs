//! `mftik_md::run` as a process: C4 on a socketpair, a real nats-server, SYM
//! answered by this test, and a venue that is a TCP connection to this test.
//! What the core decides without IO is in `src/core_tests.rs`; the whole
//! contract is `mftiko-conformance -plane md`. This is what those two do not
//! reach: NATS going away, a source that blocks or panics, each way to end.
//!
//! With `MFTIK_PYTHON`, the worker is the same source in Python instead,
//! `crates/mftik-py/tests/pystrategies/md_scripted.py` (E09-05).

use std::collections::{BTreeMap, HashMap};
use std::env;
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use mftik_md::event::{Trade, feed_event::Event};
use mftik_md::{Config, Feed, Init, Level, Link, Side, Source, TOPIC_BOOK, event};
use mftik_proto::wire::mftiko::common::v1::{Outcome, Version};
use mftik_proto::wire::mftiko::md::v1::{FeedEvent, ViewReply, view_reply};
use mftik_proto::wire::mftiko::mdctl::v1::{
    AtomAssignment, Desired, FeedState, InitPayload, NatsCredentials, Report,
};
use mftik_proto::wire::mftiko::sym::v1::{self as sym, SymbolInfo, SymbolStatus, reply, request};
use mftik_proto::wire::mftiko::worker::v1::{self as worker, Verb, worker_down, worker_up};
use mftik_testkit::{
    FUSE, Nats, NatsServer, Shim, TEST_RELEASE, WORKER_ENV, WorkerSpawn, start_nats,
};
use prost::Message;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

const TRADE: &str = "trade.Mexc_Spot_BTCUSDT";
const BOOK: &str = "orderbook_delta.Mexc_Spot_BTCUSDT";
const KLINE: &str = "kline_1m.Mexc_Spot_BTCUSDT";
const TICKER: &str = "Mexc_Spot_BTCUSDT";
const FEEDS: &str = "md.v1.f.tw.src0";
const VIEWS: &str = "md.v1.view.tw.src0";

// ---------- the worker: a source whose venue speaks one line a command ----------

struct Scripted(String);

fn open(init: Init) -> Result<Scripted, String> {
    match String::from_utf8(init.params).unwrap_or_default() {
        addr if addr.is_empty() => Err("params: no venue".into()),
        addr => Ok(Scripted(addr)),
    }
}

fn level(price: &str) -> [Level; 1] {
    let price = price.parse().expect("price");
    [Level { price, size: 1.0 }]
}

impl Source for Scripted {
    fn accept(&self, feed: &Feed) -> Result<(), String> {
        match feed.topic.as_str() {
            "trade" | TOPIC_BOOK => Ok(()),
            _ => Err("no such topic here".into()),
        }
    }

    async fn connect(&self, link: &mut Link) -> Result<(), String> {
        let failed = |err: std::io::Error| err.to_string();
        let stream = tokio::net::TcpStream::connect(&self.0).await;
        let (read, mut write) = stream.map_err(failed)?.into_split();
        link.up();
        let mut lines = tokio::io::BufReader::new(read).lines();
        let mut subs: BTreeMap<String, Feed> = BTreeMap::new();
        loop {
            let now: BTreeMap<String, Feed> = link
                .feeds()
                .into_iter()
                .map(|f| (f.key().to_owned(), f))
                .collect();
            let mut ask = String::new();
            for key in subs.keys().filter(|k| !now.contains_key(*k)) {
                ask += &format!("unsub {key}\n");
            }
            for key in now.keys().filter(|k| !subs.contains_key(*k)) {
                ask += &format!("sub {key}\n");
            }
            subs = now;
            write.write_all(ask.as_bytes()).await.map_err(failed)?;
            let line = tokio::select! {
                line = lines.next_line() => line.map_err(failed)?.ok_or("the venue hung up")?,
                () = link.changed() => continue,
            };
            let words: Vec<&str> = line.split(' ').collect();
            match words.as_slice() {
                ["block", ms] => {
                    std::thread::sleep(Duration::from_millis(ms.parse().expect("ms")));
                }
                ["panic"] => panic!("told to"),
                [command, key, rest @ ..] => {
                    let Some(feed) = subs.get(*key) else { continue };
                    match (*command, rest) {
                        ("ack", []) => link.subscribed(feed),
                        ("trade", [id]) => {
                            let trade = Trade {
                                trade_id: (*id).to_owned(),
                                price: 1.0,
                                qty: 1.0,
                                ..Trade::default()
                            };
                            link.send(feed, Event::Trade(trade));
                        }
                        ("reset", [bid, ask]) => {
                            link.reset_book(feed, &level(bid), &level(ask), 0)
                                .expect("reset");
                        }
                        other => panic!("{other:?}"),
                    }
                }
                other => panic!("{other:?}"),
            }
        }
    }
}

#[test]
fn worker_entry() {
    if env::var_os(WORKER_ENV).is_some() {
        mftik_md::run(Config::new("scripted", TEST_RELEASE), open);
    }
}

/// The interpreter of the Python source, when it is the one under test.
fn python() -> Option<std::ffi::OsString> {
    env::var_os("MFTIK_PYTHON")
}

fn spawn(nats_url: &str) -> Shim {
    let Some(python) = python() else {
        return Shim::spawn(nats_url);
    };
    let sources = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../mftik-py/tests/pystrategies"
    );
    let worker = WorkerSpawn::new(python)
        .args(["-m", "mftik.md.run", "md_scripted:Scripted"])
        .env("PYTHONPATH", sources)
        .env("MFTIK_RELEASE", TEST_RELEASE);
    Shim::spawn_worker(nats_url, worker)
}

// ---------- this side ----------

/// NATS with SYM on it, as the rest of the platform sees it.
struct Platform {
    nats: Nats,
    rt: tokio::runtime::Runtime,
    client: async_nats::Client,
    rows: Arc<Mutex<HashMap<String, SymbolInfo>>>,
    events: mpsc::Receiver<(String, Vec<u8>)>,
}

/// One message on `md.v1.f.…`, taken apart.
#[derive(Debug)]
struct Published {
    feed: String,
    epoch: u64,
    seq: u64,
    event: FeedEvent,
}

fn row(uid: u32, status: SymbolStatus) -> SymbolInfo {
    SymbolInfo {
        universal_ticker: TICKER.into(),
        exch_ticker: "BTCUSDT".into(),
        uid,
        status: status.into(),
        filters: HashMap::from([("price_tick".into(), sym::Bound { value: Some(0.01) })]),
        ..SymbolInfo::default()
    }
}

fn answer(rows: &HashMap<String, SymbolInfo>, body: &[u8]) -> Vec<u8> {
    let result = match sym::Request::decode(body).expect("sym request").req {
        Some(request::Req::Get(get)) => match rows.get(&get.universal_ticker) {
            Some(info) => reply::Result::Info(info.clone()),
            None => return b"\x00\x01\x00\x02\x00\x09not_found".to_vec(),
        },
        _ => reply::Result::Revisions(sym::RevisionList::default()),
    };
    sym::Reply {
        result: Some(result),
        ..sym::Reply::default()
    }
    .encode_to_vec()
}

impl Platform {
    fn start() -> Platform {
        let nats = start_nats();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("runtime");
        let dial = mftik_rt::nats::dial(&nats.url, &nats.creds, FUSE, None);
        let client = rt.block_on(dial).expect("the test connects");
        let rows = HashMap::from([(TICKER.to_owned(), row(7, SymbolStatus::Tradable))]);
        let rows = Arc::new(Mutex::new(rows));
        let (tx, events) = mpsc::channel();
        rt.block_on(async {
            let mut asked = client.subscribe("sym").await.expect("sym");
            let mut feeds = client.subscribe(format!("{FEEDS}.>")).await.expect("feeds");
            client.flush().await.expect("flush");
            let (client, rows) = (client.clone(), Arc::clone(&rows));
            tokio::spawn(async move {
                while let Some(msg) = asked.next().await {
                    let body = answer(&rows.lock().unwrap(), &msg.payload);
                    let _ = client.publish(msg.reply.expect("inbox"), body.into()).await;
                }
            });
            tokio::spawn(async move {
                while let Some(msg) = feeds.next().await {
                    let _ = tx.send((msg.subject.to_string(), msg.payload.to_vec()));
                }
            });
        });
        Platform {
            nats,
            rt,
            client,
            rows,
            events,
        }
    }

    #[track_caller]
    fn published(&self) -> Published {
        let (subject, msg) = self.events.recv_timeout(FUSE).expect("an event");
        let word = |at: usize| u64::from_le_bytes(msg[at..at + 8].try_into().unwrap());
        Published {
            feed: subject[FEEDS.len() + 1..].to_owned(),
            epoch: word(16),
            seq: word(24),
            event: FeedEvent::decode(&msg[40..]).expect("FeedEvent"),
        }
    }

    fn view(&self, feed: &str) -> Option<ViewReply> {
        let ask = self.client.request(format!("{VIEWS}.{feed}"), "".into());
        let msg = self.rt.block_on(ask).ok()?;
        Some(ViewReply::decode(msg.payload).expect("ViewReply"))
    }

    /// Changes SYM's row and says so, as SYM does.
    fn relist(&self, info: SymbolInfo) {
        self.rows.lock().unwrap().insert(TICKER.into(), info);
        let client = self.client.clone();
        self.rt.block_on(async move {
            let subject = "sym.v1.changed.Mexc.Spot";
            client.publish(subject, "".into()).await.expect("publish");
            client.flush().await.expect("flush");
        });
    }

    /// Stops nats-server and starts it again on the same port.
    fn restart_nats(mut self, meanwhile: impl FnOnce()) -> Self {
        let conf = self.nats._dir.0.join("nats-server.conf");
        let text = std::fs::read_to_string(&conf).expect("config");
        let port = self.nats.server.port();
        let text = text.replace("127.0.0.1:-1", &format!("127.0.0.1:{port}"));
        std::fs::write(&conf, text).expect("config");
        let Nats {
            server,
            url,
            creds,
            _dir,
        } = self.nats;
        drop(server);
        meanwhile();
        let args = ["-c".as_ref(), conf.as_os_str()];
        self.nats = Nats {
            server: NatsServer::start(args),
            url,
            creds,
            _dir,
        };
        self
    }
}

/// The venue's end of one connection.
struct Venue {
    write: TcpStream,
    read: BufReader<TcpStream>,
}

impl Venue {
    fn accept(listener: &TcpListener) -> Venue {
        let (stream, _) = listener.accept().expect("accept");
        stream.set_read_timeout(Some(FUSE)).expect("timeout");
        Venue {
            write: stream.try_clone().expect("clone"),
            read: BufReader::new(stream),
        }
    }

    #[track_caller]
    fn hears(&mut self, want: &str) {
        let mut line = String::new();
        self.read.read_line(&mut line).expect("a line");
        assert_eq!(line.trim_end(), want);
    }

    fn says(&mut self, line: &str) {
        writeln!(self.write, "{line}").expect("write");
    }
}

/// The shim, for an MD worker.
struct Md {
    shim: Shim,
    beats: u64,
    reports: Vec<Report>,
    lives: u64,
}

impl Md {
    /// Everything up to `Stage(running)`, with the venue at `addr`.
    fn running(platform: &Platform, addr: &str) -> Md {
        let mut md = Md::greeted(platform);
        md.init(platform, addr, true);
        md.done(Verb::Init, None);
        md.shim.send(worker_down::Msg::Start(worker::Start {
            contract: "mdctl.v1".into(),
            ..worker::Start::default()
        }));
        md.done(Verb::Start, None);
        let stage = md.next();
        assert!(matches!(&stage, worker_up::Msg::Stage(s) if s.name == "running"));
        md
    }

    fn greeted(platform: &Platform) -> Md {
        let mut md = Md {
            shim: spawn(&platform.nats.url),
            beats: 0,
            reports: Vec::new(),
            lives: 0,
        };
        let worker_up::Msg::Hello(hello) = md.next() else {
            panic!("want Hello");
        };
        assert_eq!(
            (hello.kind.as_str(), hello.release.as_str()),
            ("conn", TEST_RELEASE)
        );
        assert_eq!(hello.contracts, ["worker.v1", "mdctl.v1", "md.v1"]);
        md
    }

    fn init(&self, platform: &Platform, params: &str, nats: bool) {
        let creds = &platform.nats.creds;
        let payload = InitPayload {
            md_instance: "tw".into(),
            conn_epoch: 41,
            params: params.into(),
            feed_prefix: FEEDS.into(),
            view_prefix: VIEWS.into(),
            nats: nats.then(|| NatsCredentials {
                user_jwt: creds.user_jwt.clone(),
                seed: creds.seed.clone(),
                inbox_prefix: "_INBOX_md_src0".into(),
            }),
            ..InitPayload::default()
        };
        self.shim.send(worker_down::Msg::Init(worker::Init {
            contract: "mdctl.v1".into(),
            payload: payload.encode_to_vec(),
            ..worker::Init::default()
        }));
    }

    /// The next frame that is not a Beat. `None` at EOF.
    fn read(&mut self) -> Option<worker_up::Msg> {
        loop {
            let up: worker::WorkerUp = self.shim.frames.read_message().expect("read")?;
            match up.msg.expect("a message") {
                worker_up::Msg::Beat(beat) => {
                    self.beats += 1;
                    assert_eq!(beat.seq, self.beats);
                }
                other => return Some(other),
            }
        }
    }

    /// The next frame that is neither a Beat nor a Report.
    #[track_caller]
    fn next(&mut self) -> worker_up::Msg {
        loop {
            match self.read().expect("the worker closed fd 3") {
                worker_up::Msg::Report(r) => self.report(&r),
                other => return other,
            }
        }
    }

    fn report(&mut self, report: &worker::Report) {
        assert_eq!(report.contract, "mdctl.v1");
        let report = Report::decode(report.payload.as_slice()).expect("mdctl.Report");
        self.reports.push(report);
    }

    #[track_caller]
    fn done(&mut self, verb: Verb, error: Option<&str>) {
        let worker_up::Msg::Done(done) = self.next() else {
            panic!("want Done({verb:?})");
        };
        assert_eq!((done.verb(), done.ok), (verb, error.is_none()), "{done:?}");
        assert_eq!(done.error, error.unwrap_or_default());
    }

    fn want(&mut self, feeds: &[&str]) {
        self.lives += 1;
        let desired = Desired {
            version: Some(Version {
                epoch: 1,
                seq: self.lives,
            }),
            atoms: vec![AtomAssignment {
                feeds: feeds.iter().map(|f| (*f).to_owned()).collect(),
                ..AtomAssignment::default()
            }],
        };
        let digest = format!("live-{}", self.lives);
        self.shim.send(worker_down::Msg::Live(worker::Live {
            contract: "mdctl.v1".into(),
            payload: desired.encode_to_vec(),
            digest: digest.clone(),
        }));
        let applied = self.next();
        assert!(matches!(&applied, worker_up::Msg::Applied(a) if a.digest == digest));
    }

    /// Waits for a Report that `ok` accepts; the last one counts too.
    #[track_caller]
    fn until(&mut self, what: &str, ok: impl Fn(&Report) -> bool) -> Report {
        let end = Instant::now() + FUSE;
        loop {
            if let Some(last) = self.reports.last().filter(|r| ok(r)) {
                return last.clone();
            }
            assert!(Instant::now() < end, "{what}: {:?}", self.reports.last());
            match self.read().expect("the worker closed fd 3") {
                worker_up::Msg::Report(r) => self.report(&r),
                other => panic!("{what}: unexpected {other:?}"),
            }
        }
    }

    /// Waits until `feed` is in `state`, and returns its reason.
    #[track_caller]
    fn state(&mut self, feed: &str, state: FeedState) -> String {
        let of = |r: &Report| r.feeds.iter().find(|f| f.feed == feed).cloned();
        let report = self.until(feed, |r| of(r).is_some_and(|f| f.state() == state));
        of(&report).expect("the feed").reason
    }

    /// `Exiting`, `Stopped`, EOF, and the exit code. No Report in between.
    #[track_caller]
    fn ends(mut self, outcome: Outcome, reason: &str, stopped: bool, code: i32) {
        let worker_up::Msg::Exiting(exiting) = self.next() else {
            panic!("want Exiting");
        };
        assert_eq!(
            (exiting.outcome(), exiting.reason.as_str()),
            (outcome, reason)
        );
        let last = self.read();
        assert!(
            matches!(&last, Some(worker_up::Msg::Stopped(s)) if s.on_stop_completed == stopped),
            "{last:?}"
        );
        assert_eq!(self.read(), None, "after Stopped");
        assert_eq!(self.shim.child.wait().expect("wait").code(), Some(code));
    }
}

fn venue() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("address").to_string();
    (listener, addr)
}

/// A worker that serves the trade and book feeds.
fn serving(platform: &Platform) -> (Md, Venue, TcpListener) {
    let (listener, addr) = venue();
    let mut md = Md::running(platform, &addr);
    md.want(&[BOOK, TRADE]);
    let mut venue = Venue::accept(&listener);
    venue.hears(&format!("sub {BOOK}"));
    venue.hears(&format!("sub {TRADE}"));
    venue.says(&format!("ack {BOOK}"));
    venue.says(&format!("ack {TRADE}"));
    md.state(BOOK, FeedState::Subscribed);
    md.state(TRADE, FeedState::Subscribed);
    (md, venue, listener)
}

fn trade_id(published: &Published) -> &str {
    match &published.event.event {
        Some(Event::Trade(trade)) => &trade.trade_id,
        other => panic!("not a trade: {other:?}"),
    }
}

#[test]
fn a_feed_goes_from_the_list_to_events_and_views() {
    let platform = Platform::start();
    let (mut md, mut venue, _listener) = serving(&platform);
    let last = md.reports.last().expect("report");
    assert_eq!((last.conn_epoch, last.bus_up), (42, Some(true)));

    md.want(&[BOOK, TRADE, KLINE]);
    assert_eq!(md.state(KLINE, FeedState::Rejected), "no such topic here");

    venue.says(&format!("trade {TRADE} a"));
    let got = platform.published();
    assert_eq!((got.feed.as_str(), got.epoch, got.seq), (TRADE, 42, 1));
    assert_eq!((got.event.uid, trade_id(&got)), (7, "a"));
    let Some(view_reply::Result::Tape(page)) = platform.view(TRADE).expect("tape").result else {
        panic!("no tape");
    };
    assert_eq!(page.events.len(), 1);

    assert_eq!(platform.view(BOOK).expect("book").error, "not_synced");
    venue.says(&format!("reset {BOOK} 1.00 1.01"));
    assert_eq!(platform.published().feed, BOOK);
    let Some(view_reply::Result::Book(book)) = platform.view(BOOK).expect("book").result else {
        panic!("no book");
    };
    assert_eq!((book.bids[0].price, book.asks[0].price), (1.0, 1.01));

    // Off the list: the venue hears of it, and nobody answers md.view.
    md.want(&[BOOK]);
    venue.hears(&format!("unsub {TRADE}"));
    let end = Instant::now() + FUSE;
    while platform.view(TRADE).is_some() {
        assert!(Instant::now() < end, "md.view still answers");
    }

    md.shim.send(worker_down::Msg::Stop(worker::Stop {
        reason: "stop".into(),
        grace_ms: 5000,
    }));
    md.ends(Outcome::Done, "stop", true, 0);
}

#[test]
fn a_lost_venue_is_dialled_again_under_the_next_number() {
    let platform = Platform::start();
    let (mut md, mut venue, listener) = serving(&platform);
    venue.says(&format!("trade {TRADE} a"));
    assert_eq!(platform.published().epoch, 42);
    drop(venue);
    md.state(TRADE, FeedState::Pending);
    let mut venue = Venue::accept(&listener);
    md.until("43", |r| r.conn_epoch == 43);
    venue.hears(&format!("sub {BOOK}"));
    venue.hears(&format!("sub {TRADE}"));
    venue.says(&format!("ack {TRADE}"));
    md.state(TRADE, FeedState::Subscribed);
    venue.says(&format!("trade {TRADE} b"));
    let got = platform.published();
    assert_eq!((got.epoch, got.seq, trade_id(&got)), (43, 1, "b"));
    let Some(view_reply::Result::Tape(page)) = platform.view(TRADE).expect("tape").result else {
        panic!("no tape");
    };
    assert_eq!((page.events.len(), page.gaps.len()), (2, 1));
}

#[test]
fn a_halt_and_a_relist_arrive_by_notice() {
    let platform = Platform::start();
    let (mut md, mut venue, _listener) = serving(&platform);
    platform.relist(row(7, SymbolStatus::Halted));
    assert_eq!(md.state(TRADE, FeedState::Pending), "HALTED");
    venue.hears(&format!("unsub {BOOK}"));
    venue.hears(&format!("unsub {TRADE}"));
    platform.relist(row(8, SymbolStatus::Tradable));
    venue.hears(&format!("sub {BOOK}"));
    venue.hears(&format!("sub {TRADE}"));
    venue.says(&format!("ack {TRADE}"));
    md.state(TRADE, FeedState::Subscribed);
    venue.says(&format!("trade {TRADE} a"));
    assert_eq!(platform.published().event.uid, 8);
}

#[test]
fn nats_going_away_is_reported_and_everything_is_back_after_it() {
    let platform = Platform::start();
    let (mut md, mut venue, _listener) = serving(&platform);
    venue.says(&format!("trade {TRADE} a"));
    platform.published();
    let platform = platform.restart_nats(|| {
        let down = md.until("bus down", |r| r.bus_up == Some(false));
        let trade = down.feeds.iter().find(|f| f.feed == TRADE).expect("feed");
        assert_eq!(
            trade.state(),
            FeedState::Subscribed,
            "the venue is still there"
        );
    });
    md.until("bus up", |r| r.bus_up == Some(true));
    // Both ends reconnect on their own time, so ask until it answers.
    let end = Instant::now() + FUSE;
    let mut n = 0;
    let seq = loop {
        assert!(Instant::now() < end, "no event after the restart");
        n += 1;
        venue.says(&format!("trade {TRADE} after-{n}"));
        if let Ok((_, msg)) = platform.events.recv_timeout(Duration::from_millis(200)) {
            break u64::from_le_bytes(msg[24..32].try_into().unwrap());
        }
    };
    assert!(
        seq > 1,
        "the venue's connection is the same, so seq goes on"
    );
    while platform.view(TRADE).is_none() {
        assert!(
            Instant::now() < end,
            "md.view does not answer after the restart"
        );
    }
    platform.relist(row(7, SymbolStatus::Halted));
    assert_eq!(
        md.state(TRADE, FeedState::Pending),
        "HALTED",
        "sym notices too"
    );
}

#[test]
fn beat_goes_on_while_the_source_blocks() {
    let platform = Platform::start();
    let (mut md, mut venue, _listener) = serving(&platform);
    venue.says("block 4500");
    let (start, before) = (Instant::now(), md.beats);
    while md.beats < before + 3 {
        let up: Option<worker::WorkerUp> = md.shim.frames.read_message().expect("read");
        if matches!(up.expect("open").msg, Some(worker_up::Msg::Beat(_))) {
            md.beats += 1;
        }
    }
    let took = start.elapsed();
    assert!(took < Duration::from_millis(4500), "{took:?}");
}

#[test]
fn a_panic_in_the_source_ends_the_worker_as_crashed() {
    if python().is_some() {
        return; // an exception in Python is the next test
    }
    let platform = Platform::start();
    let (md, mut venue, _listener) = serving(&platform);
    venue.says("panic");
    md.ends(Outcome::Crashed, "the source panicked", true, 20);
}

/// Python only. Every method of `mftik.md.Link` that publishes, field by field,
/// and then the calls that must raise, which the source checks itself.
#[test]
fn python_keywords_end_up_in_their_fields() {
    if python().is_none() {
        return;
    }
    let platform = Platform::start();
    let (_md, mut venue, _listener) = serving(&platform);
    venue.says(&format!("events {TRADE}"));
    let at = |exch_ts_ns| Some(event::Meta { exch_ts_ns });
    let want = [
        Event::AggTrade(event::AggTrade {
            meta: at(4),
            trade_id: "a".into(),
            price: 1.5,
            qty: 2.5,
            side: Side::Sell.into(),
            first_trade_id: "b".into(),
            last_trade_id: "c".into(),
            match_count: 3,
        }),
        Event::BestQuote(event::BestQuote {
            meta: at(5),
            bid: 1.5,
            bid_qty: 2.5,
            ask: 3.5,
            ask_qty: 4.5,
        }),
        Event::Kline(event::Kline {
            meta: at(8),
            interval: "1m".into(),
            open_time_ns: 1,
            open: 2.5,
            high: 3.5,
            low: 4.5,
            close: 5.5,
            volume: 6.5,
            quote_volume: Some(7.5),
            closed: true,
        }),
        Event::Ticker(event::Ticker {
            meta: at(8),
            last: Some(1.5),
            open_24h: Some(2.5),
            high_24h: Some(3.5),
            low_24h: Some(4.5),
            volume_24h: Some(5.5),
            quote_volume_24h: Some(6.5),
            change_pct_24h: Some(7.5),
        }),
        // 0 is a value, and what is left out is not 0.
        Event::Ticker(event::Ticker {
            meta: at(0),
            last: Some(0.0),
            ..event::Ticker::default()
        }),
        Event::Liquidation(event::Liquidation {
            meta: at(3),
            side: Side::Buy.into(),
            price: 1.5,
            qty: 2.5,
        }),
        Event::FundingRate(event::FundingRate {
            meta: at(4),
            rate: 1.5,
            next_funding_ns: 2,
            interval_s: Some(3),
        }),
        Event::OpenInterest(event::OpenInterest {
            meta: at(3),
            open_interest: 1.5,
            open_interest_value: Some(2.5),
        }),
        Event::Greeks(event::Greeks {
            meta: at(11),
            delta: Some(1.5),
            gamma: Some(2.5),
            vega: Some(3.5),
            theta: Some(4.5),
            rho: Some(5.5),
            mark_iv: Some(6.5),
            bid_iv: Some(7.5),
            ask_iv: Some(8.5),
            mark_price: Some(9.5),
            underlying_price: Some(10.5),
        }),
        Event::MarkPrice(event::MarkPrice {
            meta: at(3),
            mark_price: 1.5,
            index_price: Some(2.5),
        }),
    ];
    for want in want {
        assert_eq!(platform.published().event.event, Some(want));
    }

    venue.says(&format!("errors {TRADE} {BOOK}"));
    let mut books = 0;
    loop {
        let got = platform.published();
        if got.feed == TRADE {
            assert_eq!((got.epoch, trade_id(&got)), (42, "checked"));
            break;
        }
        books += 1;
    }
    assert_eq!(books, 3, "one reset and two updates");
}

/// Python only. An exception ends the connection and not the worker, and
/// `sys.exit()` is no different. A decode that keeps the GIL holds up neither
/// Beat, nor an answer to `md.view`, nor the end.
#[test]
fn a_python_source_that_raises_dials_again() {
    if python().is_none() {
        return;
    }
    let platform = Platform::start();
    let (mut md, mut venue, listener) = serving(&platform);
    venue.says(&format!("trade {TRADE} a"));
    platform.published();
    venue.says("burn 3000");
    let start = Instant::now();
    std::thread::sleep(Duration::from_millis(200));
    while start.elapsed() < Duration::from_millis(2500) {
        let asked = Instant::now();
        assert!(platform.view(TRADE).is_some());
        let took = asked.elapsed();
        assert!(took < Duration::from_millis(100), "md.view took {took:?}");
    }
    for (epoch, word) in [(43, "panic"), (44, "exit")] {
        venue.says(word);
        venue = Venue::accept(&listener);
        md.until(word, |r| r.conn_epoch == epoch);
        venue.hears(&format!("sub {BOOK}"));
        venue.hears(&format!("sub {TRADE}"));
    }
    venue.says("hold");
    std::thread::sleep(Duration::from_millis(200));
    let start = Instant::now();
    md.shim.send(worker_down::Msg::Stop(worker::Stop {
        reason: "stop".into(),
        grace_ms: 5000,
    }));
    md.ends(Outcome::Done, "stop", true, 0);
    let took = start.elapsed();
    assert!(took < Duration::from_secs(2), "the end took {took:?}");
}

#[test]
fn sigterm_is_a_stop() {
    let platform = Platform::start();
    let (md, _venue, _listener) = serving(&platform);
    // SAFETY: kill on a child this test has not waited for.
    let sent = unsafe { libc::kill(md.shim.child.id() as i32, libc::SIGTERM) };
    assert_eq!(sent, 0);
    md.ends(Outcome::Done, "signal", true, 0);
}

#[test]
fn a_shim_that_is_gone_ends_the_worker() {
    let platform = Platform::start();
    let (md, _venue, _listener) = serving(&platform);
    let both = std::net::Shutdown::Both;
    md.shim.sock.shutdown(both).expect("shutdown");
    let mut child = md.shim.child;
    let end = Instant::now() + FUSE;
    let status = loop {
        if let Some(status) = child.try_wait().expect("wait") {
            break status;
        }
        assert!(Instant::now() < end, "the worker outlived its shim");
        std::thread::sleep(Duration::from_millis(10));
    };
    assert_eq!(status.code(), Some(0));
}

#[test]
fn an_init_it_cannot_use_says_why_and_exits_10() {
    let platform = Platform::start();
    for (params, nats, why) in [
        ("127.0.0.1:1", false, "init: nats is required"),
        ("", true, "params: no venue"),
    ] {
        let why = match python() {
            Some(_) if nats => format!("ValueError: {why}"),
            _ => why.to_owned(),
        };
        let why = why.as_str();
        let mut md = Md::greeted(&platform);
        md.init(&platform, params, nats);
        md.done(Verb::Init, Some(why));
        md.ends(Outcome::InitFailed, why, false, 10);
    }
}
