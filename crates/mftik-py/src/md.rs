//! `mftik.md`: an MD worker whose source is a Python class (PROTOCOL §13).
//!
//! The source runs on an asyncio loop on Python's main thread. C4 has a thread
//! of its own, and NATS, SYM, and `md.view` are on `mftik-io`. Those threads
//! never take the GIL, so a decode that holds it holds up nothing but itself:
//! they leave an [`Ask`] and write one byte to a socket the loop watches, and
//! `python/mftik/md/run.py` answers. The other way, a call on [`PyLink`] takes
//! the worker's lock for as long as it takes to encode one event.

use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::{ErrorKind, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::sync::{Arc, Mutex, PoisonError, mpsc};
use std::time::Duration;

use mftik_md::event::feed_event::Event;
use mftik_md::event::{
    AggTrade, BestQuote, FundingRate, Greeks, Kline, Liquidation, MarkPrice, Meta, OpenInterest,
    Ticker, Trade,
};
use mftik_md::{Config, Feed, Init, Level, Link, Side, Source, Top};
use pyo3::conversion::IntoPyObjectExt;
use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyList, PyString, PyTuple};
use tokio::sync::oneshot;

use crate::error::Error;
use crate::proto::repr_value;
use crate::sdk::{PyInfo, PyUniversalTicker, enum_arg};

pyo3::create_exception!(
    mftik.md,
    Refused,
    Error,
    "Raised by `accept`: this source will never serve the feed. The text is the reason."
);
pyo3::create_exception!(mftik.md, BookError, Error, "The book was not published.");
pyo3::create_exception!(
    mftik.md,
    NotServed,
    BookError,
    "The connection does not serve the feed: it left the list, its instrument is not tradable, or the connection is gone."
);
pyo3::create_exception!(
    mftik.md,
    NotSynced,
    BookError,
    "There has been no reset_book since the connection came up, the last loss, or the last halt."
);
pyo3::create_exception!(
    mftik.md,
    Crossed,
    BookError,
    "The update would cross the book, so one was missed. The book is dropped and needs a reset_book."
);
pyo3::create_exception!(
    mftik.md,
    NoTick,
    BookError,
    "SYM has no usable price_tick for the instrument."
);

/// What is left of stdout and stderr at the end gets this long.
const LAST_WORDS: Duration = Duration::from_millis(500);

type Answer = oneshot::Sender<Result<(), String>>;
/// The kind of an [`Ask`], what it is about, and how to answer it.
type Asked = (&'static str, Py<PyAny>, Option<PyAnswer>);

/// Something for the source, in the order it happened.
enum Ask {
    Open(Init, Answer),
    Accept(Feed, Answer),
    Connect(Link, Answer),
    /// `Link.changed` of the connection with this conn_epoch.
    Changed(u64),
    /// The worker is ending, and with it this connection.
    Cancel(u64),
}

struct Inbox {
    asks: Mutex<Vec<Ask>>,
    wake: UnixStream,
}

impl Inbox {
    fn ask(&self, ask: Ask) {
        self.asks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(ask);
        // A socket that is full has a byte waiting already.
        let _ = (&self.wake).write(&[0]);
    }

    /// Waits for the source's answer. Not for the IO thread.
    fn wait(&self, ask: impl FnOnce(Answer) -> Ask) -> Result<(), String> {
        let (answer, answered) = oneshot::channel();
        self.ask(ask(answer));
        answered.blocking_recv().unwrap_or_else(|_| no_answer())
    }
}

fn no_answer() -> Result<(), String> {
    Err("the source did not answer".to_owned())
}

/// The [`Source`] on this side of the inbox.
struct Remote(Arc<Inbox>);

impl Source for Remote {
    fn accept(&self, feed: &Feed) -> Result<(), String> {
        self.0.wait(|answer| Ask::Accept(feed.clone(), answer))
    }

    async fn connect(&self, link: &mut Link) -> Result<(), String> {
        /// `mftik_md` drops this future when the worker ends.
        struct Dropped<'a>(Option<&'a Inbox>, u64);
        impl Drop for Dropped<'_> {
            fn drop(&mut self) {
                if let Some(inbox) = self.0 {
                    inbox.ask(Ask::Cancel(self.1));
                }
            }
        }
        let epoch = link.epoch();
        let (answer, mut answered) = oneshot::channel();
        self.0.ask(Ask::Connect(link.clone(), answer));
        let mut dropped = Dropped(Some(&self.0), epoch);
        loop {
            tokio::select! {
                biased;
                result = &mut answered => {
                    dropped.0 = None;
                    return result.unwrap_or_else(|_| no_answer());
                }
                () = link.changed() => self.0.ask(Ask::Changed(epoch)),
            }
        }
    }
}

/// The native end of `python -m mftik.md.run`.
#[pyclass(frozen, module = "mftik.md", name = "_Host")]
pub(crate) struct PyHost {
    inbox: Arc<Inbox>,
    awake: UnixStream,
}

#[pymethods]
impl PyHost {
    /// Starts C4, so `Hello` and Beat are out while the source is still being
    /// imported. The process ends from there.
    #[new]
    fn new(component: &str, release: &str) -> PyResult<Self> {
        let (wake, awake) = UnixStream::pair()?;
        wake.set_nonblocking(true)?;
        awake.set_nonblocking(true)?;
        let inbox = Arc::new(Inbox {
            asks: Mutex::new(Vec::new()),
            wake,
        });
        mftik_rt::exit::set_before_exit(flush);
        mftik_rt::log::set_component(component);
        mftik_rt::log::set_strategy_identity(release, "");
        let config = Config::new(component, release);
        let remote = Remote(Arc::clone(&inbox));
        std::thread::Builder::new()
            .name("mftik-c4".into())
            .spawn(move || {
                mftik_md::run(config, move |init: Init| {
                    remote.0.wait(|answer| Ask::Open(init, answer))?;
                    Ok(remote)
                })
            })?;
        Ok(Self { inbox, awake })
    }

    /// Readable when [`PyHost::take`] has something.
    fn fileno(&self) -> i32 {
        self.awake.as_raw_fd()
    }

    /// What has been asked since the last call.
    fn take(&self, py: Python<'_>) -> PyResult<Vec<Asked>> {
        let mut seen = [0; 256];
        loop {
            match (&self.awake).read(&mut seen) {
                Ok(n) if n == seen.len() => {}
                Err(err) if err.kind() == ErrorKind::Interrupted => {}
                _ => break,
            }
        }
        let asks = std::mem::take(
            &mut *self
                .inbox
                .asks
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        );
        asks.into_iter().map(|ask| to_python(py, ask)).collect()
    }
}

fn to_python(py: Python<'_>, ask: Ask) -> PyResult<Asked> {
    Ok(match ask {
        Ask::Open(init, answer) => {
            let init = PyInit {
                instance: init.instance,
                params: init.params,
            };
            ("open", init.into_py_any(py)?, Some(PyAnswer::new(answer)))
        }
        Ask::Accept(feed, answer) => {
            let feed = PyFeed::wrap(py, feed)?;
            ("accept", feed.into_py_any(py)?, Some(PyAnswer::new(answer)))
        }
        Ask::Connect(link, answer) => {
            let link = PyLink { link };
            (
                "connect",
                link.into_py_any(py)?,
                Some(PyAnswer::new(answer)),
            )
        }
        Ask::Changed(epoch) => ("changed", epoch.into_py_any(py)?, None),
        Ask::Cancel(epoch) => ("cancel", epoch.into_py_any(py)?, None),
    })
}

/// Call it once: with None for yes, or with what went wrong.
#[pyclass(frozen, module = "mftik.md", name = "_Answer")]
pub(crate) struct PyAnswer(Mutex<Option<Answer>>);

impl PyAnswer {
    fn new(answer: Answer) -> Self {
        Self(Mutex::new(Some(answer)))
    }
}

#[pymethods]
impl PyAnswer {
    fn __call__(&self, error: Option<String>) {
        let answer = self.0.lock().unwrap_or_else(PoisonError::into_inner).take();
        if let Some(answer) = answer {
            let _ = answer.send(error.map_or(Ok(()), Err));
        }
    }
}

/// Python's own stdout and stderr, before `_exit` drops their buffers. The
/// source may be in C code that keeps the GIL, and the end does not wait for
/// that.
fn flush(_code: i32) {
    let (done, flushed) = mpsc::channel();
    let _ = std::thread::Builder::new().spawn(move || {
        Python::attach(crate::flush_streams);
        let _ = done.send(());
    });
    let _ = flushed.recv_timeout(LAST_WORDS);
}

/// What a session declared for this source.
#[pyclass(frozen, module = "mftik.md", name = "Init")]
pub(crate) struct PyInit {
    #[pyo3(get)]
    instance: String,
    params: Vec<u8>,
}

#[pymethods]
impl PyInit {
    #[new]
    #[pyo3(signature = (*, instance = String::new(), params = Vec::new()))]
    fn new(instance: String, params: Vec<u8>) -> Self {
        Self { instance, params }
    }

    #[getter]
    fn params<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, &self.params)
    }

    /// Leaves the params out: they can hold a key.
    fn __repr__(&self, py: Python<'_>) -> PyResult<String> {
        let instance = repr_value(py, &self.instance)?;
        Ok(format!(
            "Init(instance={instance}, params=<{} bytes>)",
            self.params.len()
        ))
    }
}

/// One feed the source is asked to serve. Two are equal when their keys are.
#[pyclass(frozen, module = "mftik.md", name = "Feed")]
pub(crate) struct PyFeed {
    feed: Feed,
    key: Py<PyString>,
    topic: Py<PyString>,
    ticker: Py<PyUniversalTicker>,
    info: Py<PyInfo>,
}

impl PyFeed {
    fn wrap(py: Python<'_>, feed: Feed) -> PyResult<Self> {
        let info = PyInfo::from_info(py, &feed.info)?;
        Self::with_info(py, feed, info)
    }

    fn with_info(py: Python<'_>, feed: Feed, info: Py<PyInfo>) -> PyResult<Self> {
        Ok(Self {
            key: PyString::new(py, feed.key()).unbind(),
            topic: PyString::new(py, &feed.topic).unbind(),
            ticker: info.get().ticker(py)?,
            info,
            feed,
        })
    }
}

#[pymethods]
impl PyFeed {
    #[new]
    #[pyo3(signature = (*, topic, info))]
    fn new(py: Python<'_>, topic: String, info: &Bound<'_, PyInfo>) -> PyResult<Self> {
        let feed = Feed::new(topic, info.get().as_symbol()?);
        Self::with_info(py, feed, info.clone().unbind())
    }

    #[getter]
    fn key(&self, py: Python<'_>) -> Py<PyString> {
        self.key.clone_ref(py)
    }

    #[getter]
    fn topic(&self, py: Python<'_>) -> Py<PyString> {
        self.topic.clone_ref(py)
    }

    #[getter]
    fn ticker(&self, py: Python<'_>) -> Py<PyUniversalTicker> {
        self.ticker.clone_ref(py)
    }

    #[getter]
    fn info(&self, py: Python<'_>) -> Py<PyInfo> {
        self.info.clone_ref(py)
    }

    fn __eq__(&self, other: &Bound<'_, PyAny>) -> bool {
        other
            .cast::<Self>()
            .is_ok_and(|other| other.get().feed.key() == self.feed.key())
    }

    fn __hash__(&self) -> u64 {
        let mut hasher = DefaultHasher::new();
        self.feed.key().hash(&mut hasher);
        hasher.finish()
    }

    fn __str__(&self, py: Python<'_>) -> Py<PyString> {
        self.key(py)
    }

    fn __repr__(&self) -> String {
        format!("Feed({})", self.feed.key())
    }
}

/// `mftik.md.Link` without `changed`, which needs the loop.
#[pyclass(frozen, subclass, module = "mftik.md", name = "_Link")]
pub(crate) struct PyLink {
    link: Link,
}

fn number(name: &str, value: f64) -> PyResult<f64> {
    if value.is_finite() {
        Ok(value)
    } else {
        Err(PyValueError::new_err(format!("{name} is {value}")))
    }
}

/// A field the venue did not send stays unset (§13.5).
fn maybe(name: &str, value: Option<f64>) -> PyResult<Option<f64>> {
    value.map(|value| number(name, value)).transpose()
}

fn side_arg(side: &Bound<'_, PyAny>) -> PyResult<i32> {
    let side = enum_arg(side)?;
    Side::try_from(side)
        .map(i32::from)
        .map_err(|_| PyValueError::new_err(format!("side {side} is not a Side")))
}

fn levels(name: &str, side: &Bound<'_, PyAny>) -> PyResult<Vec<Level>> {
    let mut levels = Vec::with_capacity(side.len().unwrap_or(0));
    for item in side.try_iter()? {
        let item = item?;
        let pair = match (item.cast::<PyTuple>(), item.cast::<PyList>()) {
            (Ok(pair), _) if pair.len() == 2 => (pair.get_item(0)?, pair.get_item(1)?),
            (_, Ok(pair)) if pair.len() == 2 => (pair.get_item(0)?, pair.get_item(1)?),
            _ => {
                let text = format!("a level of {name} is (price, qty)");
                return Err(PyTypeError::new_err(text));
            }
        };
        levels.push(Level {
            price: number(name, pair.0.extract()?)?,
            size: number(name, pair.1.extract()?)?,
        });
    }
    Ok(levels)
}

fn top(result: Result<Top, mftik_md::BookError>) -> PyResult<(Option<f64>, Option<f64>)> {
    use mftik_md::BookError as Rust;
    match result {
        Ok(top) => Ok((top.bid, top.ask)),
        Err(Rust::NotServed) => Err(NotServed::new_err("the connection does not serve the feed")),
        Err(Rust::NotSynced) => Err(NotSynced::new_err("the book needs a reset_book first")),
        Err(Rust::Crossed) => Err(Crossed::new_err("the update crosses the book")),
        Err(Rust::NoTick) => Err(NoTick::new_err("the instrument has no price_tick")),
    }
}

impl PyLink {
    fn send(&self, feed: &PyFeed, event: Event) -> bool {
        self.link.send(&feed.feed, event)
    }
}

fn at(exch_ts_ns: i64) -> Option<Meta> {
    Some(Meta { exch_ts_ns })
}

#[pymethods]
#[allow(clippy::too_many_arguments)]
impl PyLink {
    /// The same connection, for the subclass.
    #[new]
    fn new(link: &Bound<'_, PyLink>) -> Self {
        Self {
            link: link.get().link.clone(),
        }
    }

    #[getter]
    fn epoch(&self) -> u64 {
        self.link.epoch()
    }

    fn up(&self) {
        self.link.up();
    }

    fn feeds(&self, py: Python<'_>) -> PyResult<Vec<PyFeed>> {
        let feeds = self.link.feeds();
        feeds.into_iter().map(|f| PyFeed::wrap(py, f)).collect()
    }

    fn subscribed(&self, feed: &Bound<'_, PyFeed>) {
        self.link.subscribed(&feed.get().feed);
    }

    fn waiting(&self, feed: &Bound<'_, PyFeed>, reason: String) {
        self.link.waiting(&feed.get().feed, reason);
    }

    fn refuse(&self, feed: &Bound<'_, PyFeed>, reason: String) {
        self.link.refuse(&feed.get().feed, reason);
    }

    #[pyo3(signature = (feed, *, price, qty, side, trade_id = String::new(), exch_ts_ns = 0))]
    fn trade(
        &self,
        feed: &Bound<'_, PyFeed>,
        price: f64,
        qty: f64,
        side: &Bound<'_, PyAny>,
        trade_id: String,
        exch_ts_ns: i64,
    ) -> PyResult<bool> {
        let event = Event::Trade(Trade {
            meta: at(exch_ts_ns),
            trade_id,
            price: number("price", price)?,
            qty: number("qty", qty)?,
            side: side_arg(side)?,
        });
        Ok(self.send(feed.get(), event))
    }

    #[pyo3(signature = (
        feed, *, price, qty, side, trade_id = String::new(), first_trade_id = String::new(),
        last_trade_id = String::new(), match_count = 0, exch_ts_ns = 0
    ))]
    fn agg_trade(
        &self,
        feed: &Bound<'_, PyFeed>,
        price: f64,
        qty: f64,
        side: &Bound<'_, PyAny>,
        trade_id: String,
        first_trade_id: String,
        last_trade_id: String,
        match_count: u32,
        exch_ts_ns: i64,
    ) -> PyResult<bool> {
        let event = Event::AggTrade(AggTrade {
            meta: at(exch_ts_ns),
            trade_id,
            price: number("price", price)?,
            qty: number("qty", qty)?,
            side: side_arg(side)?,
            first_trade_id,
            last_trade_id,
            match_count,
        });
        Ok(self.send(feed.get(), event))
    }

    #[pyo3(signature = (feed, *, bid, bid_qty, ask, ask_qty, exch_ts_ns = 0))]
    fn best_quote(
        &self,
        feed: &Bound<'_, PyFeed>,
        bid: f64,
        bid_qty: f64,
        ask: f64,
        ask_qty: f64,
        exch_ts_ns: i64,
    ) -> PyResult<bool> {
        let event = Event::BestQuote(BestQuote {
            meta: at(exch_ts_ns),
            bid: number("bid", bid)?,
            bid_qty: number("bid_qty", bid_qty)?,
            ask: number("ask", ask)?,
            ask_qty: number("ask_qty", ask_qty)?,
        });
        Ok(self.send(feed.get(), event))
    }

    #[pyo3(signature = (
        feed, *, interval, open_time_ns, open, high, low, close, volume, closed,
        quote_volume = None, exch_ts_ns = 0
    ))]
    fn kline(
        &self,
        feed: &Bound<'_, PyFeed>,
        interval: String,
        open_time_ns: i64,
        open: f64,
        high: f64,
        low: f64,
        close: f64,
        volume: f64,
        closed: bool,
        quote_volume: Option<f64>,
        exch_ts_ns: i64,
    ) -> PyResult<bool> {
        let event = Event::Kline(Kline {
            meta: at(exch_ts_ns),
            interval,
            open_time_ns,
            open: number("open", open)?,
            high: number("high", high)?,
            low: number("low", low)?,
            close: number("close", close)?,
            volume: number("volume", volume)?,
            quote_volume: maybe("quote_volume", quote_volume)?,
            closed,
        });
        Ok(self.send(feed.get(), event))
    }

    #[pyo3(signature = (
        feed, *, last = None, open_24h = None, high_24h = None, low_24h = None, volume_24h = None,
        quote_volume_24h = None, change_pct_24h = None, exch_ts_ns = 0
    ))]
    fn ticker(
        &self,
        feed: &Bound<'_, PyFeed>,
        last: Option<f64>,
        open_24h: Option<f64>,
        high_24h: Option<f64>,
        low_24h: Option<f64>,
        volume_24h: Option<f64>,
        quote_volume_24h: Option<f64>,
        change_pct_24h: Option<f64>,
        exch_ts_ns: i64,
    ) -> PyResult<bool> {
        let event = Event::Ticker(Ticker {
            meta: at(exch_ts_ns),
            last: maybe("last", last)?,
            open_24h: maybe("open_24h", open_24h)?,
            high_24h: maybe("high_24h", high_24h)?,
            low_24h: maybe("low_24h", low_24h)?,
            volume_24h: maybe("volume_24h", volume_24h)?,
            quote_volume_24h: maybe("quote_volume_24h", quote_volume_24h)?,
            change_pct_24h: maybe("change_pct_24h", change_pct_24h)?,
        });
        Ok(self.send(feed.get(), event))
    }

    #[pyo3(signature = (feed, *, side, price, qty, exch_ts_ns = 0))]
    fn liquidation(
        &self,
        feed: &Bound<'_, PyFeed>,
        side: &Bound<'_, PyAny>,
        price: f64,
        qty: f64,
        exch_ts_ns: i64,
    ) -> PyResult<bool> {
        let event = Event::Liquidation(Liquidation {
            meta: at(exch_ts_ns),
            side: side_arg(side)?,
            price: number("price", price)?,
            qty: number("qty", qty)?,
        });
        Ok(self.send(feed.get(), event))
    }

    #[pyo3(signature = (feed, *, rate, next_funding_ns, interval_s = None, exch_ts_ns = 0))]
    fn funding_rate(
        &self,
        feed: &Bound<'_, PyFeed>,
        rate: f64,
        next_funding_ns: i64,
        interval_s: Option<u32>,
        exch_ts_ns: i64,
    ) -> PyResult<bool> {
        let event = Event::FundingRate(FundingRate {
            meta: at(exch_ts_ns),
            rate: number("rate", rate)?,
            next_funding_ns,
            interval_s,
        });
        Ok(self.send(feed.get(), event))
    }

    #[pyo3(signature = (feed, *, open_interest, open_interest_value = None, exch_ts_ns = 0))]
    fn open_interest(
        &self,
        feed: &Bound<'_, PyFeed>,
        open_interest: f64,
        open_interest_value: Option<f64>,
        exch_ts_ns: i64,
    ) -> PyResult<bool> {
        let event = Event::OpenInterest(OpenInterest {
            meta: at(exch_ts_ns),
            open_interest: number("open_interest", open_interest)?,
            open_interest_value: maybe("open_interest_value", open_interest_value)?,
        });
        Ok(self.send(feed.get(), event))
    }

    #[pyo3(signature = (
        feed, *, delta = None, gamma = None, vega = None, theta = None, rho = None, mark_iv = None,
        bid_iv = None, ask_iv = None, mark_price = None, underlying_price = None, exch_ts_ns = 0
    ))]
    fn greeks(
        &self,
        feed: &Bound<'_, PyFeed>,
        delta: Option<f64>,
        gamma: Option<f64>,
        vega: Option<f64>,
        theta: Option<f64>,
        rho: Option<f64>,
        mark_iv: Option<f64>,
        bid_iv: Option<f64>,
        ask_iv: Option<f64>,
        mark_price: Option<f64>,
        underlying_price: Option<f64>,
        exch_ts_ns: i64,
    ) -> PyResult<bool> {
        let event = Event::Greeks(Greeks {
            meta: at(exch_ts_ns),
            delta: maybe("delta", delta)?,
            gamma: maybe("gamma", gamma)?,
            vega: maybe("vega", vega)?,
            theta: maybe("theta", theta)?,
            rho: maybe("rho", rho)?,
            mark_iv: maybe("mark_iv", mark_iv)?,
            bid_iv: maybe("bid_iv", bid_iv)?,
            ask_iv: maybe("ask_iv", ask_iv)?,
            mark_price: maybe("mark_price", mark_price)?,
            underlying_price: maybe("underlying_price", underlying_price)?,
        });
        Ok(self.send(feed.get(), event))
    }

    #[pyo3(signature = (feed, *, mark_price, index_price = None, exch_ts_ns = 0))]
    fn mark_price(
        &self,
        feed: &Bound<'_, PyFeed>,
        mark_price: f64,
        index_price: Option<f64>,
        exch_ts_ns: i64,
    ) -> PyResult<bool> {
        let event = Event::MarkPrice(MarkPrice {
            meta: at(exch_ts_ns),
            mark_price: number("mark_price", mark_price)?,
            index_price: maybe("index_price", index_price)?,
        });
        Ok(self.send(feed.get(), event))
    }

    #[pyo3(signature = (feed, bids, asks, *, exch_ts_ns = 0))]
    fn reset_book(
        &self,
        feed: &Bound<'_, PyFeed>,
        bids: &Bound<'_, PyAny>,
        asks: &Bound<'_, PyAny>,
        exch_ts_ns: i64,
    ) -> PyResult<(Option<f64>, Option<f64>)> {
        let (bids, asks) = (levels("bids", bids)?, levels("asks", asks)?);
        let feed = &feed.get().feed;
        top(self.link.reset_book(feed, &bids, &asks, exch_ts_ns))
    }

    #[pyo3(signature = (feed, bids, asks, *, exch_ts_ns = 0))]
    fn apply_book(
        &self,
        feed: &Bound<'_, PyFeed>,
        bids: &Bound<'_, PyAny>,
        asks: &Bound<'_, PyAny>,
        exch_ts_ns: i64,
    ) -> PyResult<(Option<f64>, Option<f64>)> {
        let (bids, asks) = (levels("bids", bids)?, levels("asks", asks)?);
        let feed = &feed.get().feed;
        top(self.link.apply_book(feed, &bids, &asks, exch_ts_ns))
    }

    fn lose_book(&self, feed: &Bound<'_, PyFeed>) {
        self.link.lose_book(&feed.get().feed);
    }
}

/// Adds the classes to `mftik._mftik.md`, beside `v1`.
pub(crate) fn register(py: Python<'_>, root: &Bound<'_, PyModule>) -> PyResult<()> {
    let md = root.getattr("md")?.cast_into::<PyModule>()?;
    md.add_class::<PyHost>()?;
    md.add_class::<PyAnswer>()?;
    md.add_class::<PyInit>()?;
    md.add_class::<PyFeed>()?;
    md.add_class::<PyLink>()?;
    md.add("Refused", py.get_type::<Refused>())?;
    md.add("BookError", py.get_type::<BookError>())?;
    md.add("NotServed", py.get_type::<NotServed>())?;
    md.add("NotSynced", py.get_type::<NotSynced>())?;
    md.add("Crossed", py.get_type::<Crossed>())?;
    md.add("NoTick", py.get_type::<NoTick>())?;
    Ok(())
}
