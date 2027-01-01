//! What runs beside the source: NATS, SYM, `md.view`, and the [`Link`] a
//! source publishes on. Everything here is on the IO thread.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use async_nats::{AuthError, Client, ConnectOptions, Event, RequestErrorKind};
use bytes::Bytes;
use futures_util::StreamExt;
use mftik_core::book::Level;
use mftik_core::symbol::{Info, UniversalTicker};
use mftik_core::symclient::info_from_proto;
use mftik_proto::wire::mftiko::md::v1::feed_event;
use mftik_proto::wire::mftiko::mdctl::v1::{Desired, NatsCredentials, Report};
use mftik_proto::wire::mftiko::sym::v1::{self as sym, reply, request};
use mftik_rt::clock::Clock;
use prost::Message;
use tokio::sync::{Notify, mpsc, watch};
use tokio::task::AbortHandle;

use crate::core::{BookError, Core, Feed, Out, Top};
use crate::log::Log;

const SYM: &str = "sym";
const SYM_CHANGED: &str = "sym.v1.changed.";
const SYM_TIMEOUT: Duration = Duration::from_secs(5);
/// A lost notice is found here (E04-D057).
const SYM_CHECK: Duration = Duration::from_secs(30);
const SYM_RETRY: Duration = Duration::from_secs(1);

/// Messages waiting for NATS. Past this they are dropped, and the subscriber
/// sees the hole in `seq`.
pub(crate) const OUTBOX: usize = 1 << 16;

/// Takes a Report to the shim. An error means the shim is gone.
pub(crate) type SendReport = Box<dyn Fn(Report) -> Result<(), String> + Send + Sync>;

pub(crate) struct Shared {
    core: Mutex<Core>,
    clock: Clock,
    outbox: mpsc::Sender<(String, Bytes)>,
    dropped: AtomicU64,
    report: SendReport,
    changes: watch::Sender<u64>,
    /// Look at the list and SYM again.
    kick: Notify,
    pub log: Log,
}

impl Shared {
    pub fn new(
        core: Core,
        clock: Clock,
        outbox: mpsc::Sender<(String, Bytes)>,
        report: SendReport,
        log: Log,
    ) -> Arc<Self> {
        Arc::new(Self {
            core: Mutex::new(core),
            clock,
            outbox,
            dropped: AtomicU64::new(0),
            report,
            changes: watch::channel(0).0,
            kick: Notify::new(),
            log,
        })
    }

    fn lock(&self) -> MutexGuard<'_, Core> {
        self.core.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Runs `f` on the state, then sends what it left to send. The lock is
    /// held until that is handed over, so nothing overtakes: a Report with a
    /// new conn_epoch is on fd 3 before the first message that uses it.
    pub fn with<R>(&self, f: impl FnOnce(&mut Core, i64) -> R) -> R {
        let mut core = self.lock();
        let result = f(&mut core, self.clock.now_ns());
        for out in core.take_out() {
            match out {
                Out::Publish { subject, payload } => self.post(subject, payload),
                Out::Report(report) => {
                    if let Err(err) = (self.report)(report) {
                        self.log.warn("report", &err);
                    }
                }
            }
        }
        let changes = core.changes();
        drop(core);
        self.changes.send_if_modified(|seen| {
            let moved = *seen != changes;
            *seen = changes;
            moved
        });
        result
    }

    fn post(&self, subject: String, payload: Bytes) {
        if self.outbox.try_send((subject, payload)).is_err() {
            let n = self.dropped.fetch_add(1, Ordering::Relaxed) + 1;
            if n.is_power_of_two() {
                self.log
                    .warn("nats is behind, dropping messages", &format!("{n} so far"));
            }
        }
    }

    /// `mdctl.Desired` from the agent. It does not ask SYM, so the caller can
    /// answer `Applied` at once.
    pub fn live(&self, payload: &[u8]) -> Result<(), String> {
        let desired = Desired::decode(payload).map_err(|err| format!("desired: {err}"))?;
        self.with(|core, _| core.want(desired));
        self.kick.notify_one();
        Ok(())
    }
}

/// One dial with the worker's own credentials. An error's text could quote
/// them, so it is not passed on.
pub(crate) async fn dial_nats(
    url: &str,
    creds: &NatsCredentials,
    name: &str,
    timeout: Duration,
    on_bus: Arc<dyn Fn(bool) + Send + Sync>,
) -> Option<Client> {
    let key_pair = Arc::new(nkeys::KeyPair::from_seed(&creds.seed).ok()?);
    let options = ConnectOptions::with_jwt(creds.user_jwt.clone(), move |nonce| {
        let key_pair = Arc::clone(&key_pair);
        async move { key_pair.sign(&nonce).map_err(AuthError::new) }
    })
    .event_callback(move |event| {
        match event {
            Event::Connected => on_bus(true),
            Event::Disconnected => on_bus(false),
            _ => {}
        }
        async {}
    })
    .name(name)
    .custom_inbox_prefix(&creds.inbox_prefix)
    .max_reconnects(None)
    .connection_timeout(timeout);
    match tokio::time::timeout(timeout, options.connect(url)).await {
        Ok(Ok(client)) => Some(client),
        _ => None,
    }
}

/// Publishes the outbox in order.
pub(crate) async fn publish(nats: Client, mut outbox: mpsc::Receiver<(String, Bytes)>) {
    while let Some((subject, payload)) = outbox.recv().await {
        // It fails only when the client is gone.
        if nats.publish(subject, payload).await.is_err() {
            return;
        }
    }
}

/// Keeps SYM's rows, the source's verdicts, and the `md.view` responders in
/// step with the agent's list.
pub(crate) async fn follow<A, V>(shared: Arc<Shared>, nats: Client, view_prefix: String, accept: A)
where
    A: Fn(Feed) -> V,
    V: Future<Output = Result<(), String>>,
{
    let mut views: HashMap<String, AbortHandle> = HashMap::new();
    let mut notices = None;
    loop {
        if notices.is_none() {
            notices = watch_sym(&shared, &nats).await;
        }
        let mut complete = notices.is_some();
        for ticker in shared.with(|core, _| core.take_stale()) {
            match ask(&nats, &ticker).await {
                Ok(info) => shared.with(|core, now| core.set_row(&ticker, info, now)),
                Err(err) => {
                    complete = false;
                    shared.log.warn("sym", &format!("{ticker}: {err}"));
                    shared.with(|core, _| core.sym_failed(&ticker));
                }
            }
        }
        for feed in shared.with(|core, _| core.unasked()) {
            let verdict = accept(feed.clone()).await;
            shared.with(|core, _| core.admit(feed, verdict));
        }
        complete &= bind_views(&shared, &nats, &view_prefix, &mut views).await;
        let wait = if complete { SYM_CHECK } else { SYM_RETRY };
        tokio::select! {
            () = shared.kick.notified() => {}
            () = tokio::time::sleep(wait) => shared.with(|core, _| core.mark_stale(None)),
        }
    }
}

async fn watch_sym(shared: &Arc<Shared>, nats: &Client) -> Option<AbortHandle> {
    let mut sub = nats.subscribe(format!("{SYM_CHANGED}>")).await.ok()?;
    let shared = Arc::clone(shared);
    let task = tokio::spawn(async move {
        while let Some(msg) = sub.next().await {
            let table = msg.subject.as_str().strip_prefix(SYM_CHANGED);
            let table = table.and_then(|t| t.split_once('.'));
            shared.with(|core, _| core.mark_stale(table));
            shared.kick.notify_one();
        }
    });
    Some(task.abort_handle())
}

/// SYM's row of `ticker`, `None` when it is not listed.
async fn ask(nats: &Client, ticker: &str) -> Result<Option<Info>, String> {
    if UniversalTicker::parse(ticker).is_err() {
        return Ok(None);
    }
    let get = sym::GetRequest {
        universal_ticker: ticker.to_owned(),
        ..sym::GetRequest::default()
    };
    let body = request_sym(nats, request::Req::Get(get)).await?;
    // A natsx error reply starts with 0x00, which no message does: code and
    // length in two bytes each, then `not_found: …` or another error's text.
    if body.first() == Some(&0) {
        let text = String::from_utf8_lossy(body.get(6..).unwrap_or_default()).into_owned();
        return if text.starts_with("not_found") || text.starts_with("invalid") {
            Ok(None)
        } else {
            Err(text)
        };
    }
    let reply = sym::Reply::decode(body).map_err(|err| err.to_string())?;
    match reply.result {
        Some(reply::Result::Info(info)) => info_from_proto(info).map(Some),
        _ => Err("empty reply".to_owned()),
    }
}

async fn request_sym(nats: &Client, req: request::Req) -> Result<Bytes, String> {
    let payload = sym::Request { req: Some(req) }.encode_to_vec();
    let request = async_nats::Request::new()
        .payload(payload.into())
        .timeout(Some(SYM_TIMEOUT));
    match nats.send_request(SYM, request).await {
        Ok(msg) => Ok(msg.payload),
        Err(err) => Err(match err.kind() {
            RequestErrorKind::NoResponders => "no responders".to_owned(),
            RequestErrorKind::TimedOut => "timeout".to_owned(),
            _ => err.to_string(),
        }),
    }
}

/// One responder for each feed that needs one. Says whether all are in place.
async fn bind_views(
    shared: &Arc<Shared>,
    nats: &Client,
    prefix: &str,
    views: &mut HashMap<String, AbortHandle>,
) -> bool {
    let want = shared.with(|core, _| core.viewable());
    views.retain(|key, task| {
        let keep = want.contains(key);
        if !keep {
            task.abort(); // dropping the subscriber unsubscribes it
        }
        keep
    });
    let mut added = false;
    for key in &want {
        if views.contains_key(key) {
            continue;
        }
        let Ok(mut sub) = nats.subscribe(format!("{prefix}.{key}")).await else {
            return false;
        };
        let (shared, feed) = (Arc::clone(shared), key.clone());
        let task = tokio::spawn(async move {
            while let Some(msg) = sub.next().await {
                let Some(inbox) = msg.reply else { continue };
                if let Some(body) = shared.lock().view(&feed, &msg.payload) {
                    shared.post(inbox.to_string(), body);
                }
            }
        });
        views.insert(key.clone(), task.abort_handle());
        added = true;
    }
    if added {
        // An answer to a request shows that the server has read the SUBs sent
        // before it on this connection. `sym` is the one subject the worker
        // may ask on (E24-D005); which answer does not matter.
        let _ = request_sym(nats, request::Req::Revisions(sym::RevisionsRequest {})).await;
    }
    shared.with(|core, _| want.iter().for_each(|key| core.set_viewed(key)));
    true
}

/// One connection to the source's venue, and the conn_epoch that names it.
///
/// Calls for a feed the connection does not serve, because it left the list
/// or its instrument is halted, do nothing and say so where they can.
///
/// A clone is the same connection, for a task of its own. Once `connect` has
/// returned, no clone publishes.
#[derive(Clone)]
pub struct Link {
    shared: Arc<Shared>,
    epoch: u64,
    changes: watch::Receiver<u64>,
}

impl Link {
    /// Takes the next conn_epoch and reports it, before the source dials
    /// (§13.4).
    pub(crate) fn dial(shared: &Arc<Shared>) -> Self {
        Self {
            epoch: shared.with(|core, _| core.dial()),
            changes: shared.changes.subscribe(),
            shared: Arc::clone(shared),
        }
    }

    pub(crate) fn hang_up(shared: &Shared, epoch: u64) -> bool {
        shared.with(|core, now| core.down(epoch, now))
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// The connection is established. Call it once the venue has answered the
    /// dial, before anything else here.
    pub fn up(&self) {
        self.shared.with(|core, _| core.up(self.epoch));
    }

    /// The feeds to serve now, sorted by key: on the list, accepted, and
    /// tradable. Each has SYM's row in `info`.
    pub fn feeds(&self) -> Vec<Feed> {
        self.shared.with(|core, _| core.feeds())
    }

    /// Waits until [`Link::feeds`] may have changed since the last call. It is
    /// cancel safe.
    pub async fn changed(&mut self) {
        if self.changes.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }

    /// The venue has accepted the subscription. Sessions that wait for the
    /// feed can start.
    pub fn subscribed(&self, feed: &Feed) {
        self.shared
            .with(|core, now| core.subscribed(self.epoch, feed.key(), now));
    }

    /// The feed is not there yet, and why. Sessions go on waiting, up to their
    /// `deps_timeout_s`.
    pub fn waiting(&self, feed: &Feed, reason: impl Into<String>) {
        self.shared
            .with(|core, now| core.waiting(self.epoch, feed.key(), reason.into(), now));
    }

    /// This source will never serve the feed, and why. Sessions that asked for
    /// it end, so this is not for an error that can pass.
    pub fn refuse(&self, feed: &Feed, reason: impl Into<String>) {
        self.shared
            .with(|core, _| core.refuse(self.epoch, feed.key(), reason.into()));
    }

    /// Publishes one event. Quantities are contracts times `contract_size`, and
    /// a field the venue did not send is left unset (§13.5). Books go through
    /// [`Link::reset_book`]. Says whether it was published.
    pub fn send(&self, feed: &Feed, event: feed_event::Event) -> bool {
        self.shared
            .with(|core, now| core.send(self.epoch, feed.key(), event, now))
            .is_some()
    }

    /// Publishes a whole book. It comes first on every connection, after every
    /// loss, and after a feed was away. Returns the best prices.
    pub fn reset_book(
        &self,
        feed: &Feed,
        bids: &[Level],
        asks: &[Level],
        exch_ts_ns: i64,
    ) -> Result<Top, BookError> {
        self.shared
            .with(|core, now| core.reset_book(self.epoch, feed.key(), bids, asks, exch_ts_ns, now))
    }

    /// Publishes one increment: a level's new size, 0 to delete it. Returns
    /// the best prices. After an error other than [`BookError::NotServed`] the book needs a reset.
    pub fn apply_book(
        &self,
        feed: &Feed,
        bids: &[Level],
        asks: &[Level],
        exch_ts_ns: i64,
    ) -> Result<Top, BookError> {
        self.shared
            .with(|core, now| core.apply_book(self.epoch, feed.key(), bids, asks, exch_ts_ns, now))
    }

    /// An update was missed: `md.view` answers `not_synced` until the next
    /// reset.
    pub fn lose_book(&self, feed: &Feed) {
        self.shared
            .with(|core, _| core.lose_book(self.epoch, feed.key()));
    }

    pub fn log(&self) -> &Log {
        &self.shared.log
    }
}
