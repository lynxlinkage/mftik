//! [`run`]: C4 on fd 3 around a source (PROTOCOL §5, §13.3).
//!
//! The caller's thread owns the C4 [`Machine`] and performs its effects. NATS
//! and the source run on `mftik-io`, Beat on a thread of its own, so neither a
//! slow venue nor a slow decode holds Beat up.

use std::convert::Infallible;
use std::panic::resume_unwind;
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_nats::Client;
use mftik_core::c4::{self, CallError, Effect, Machine, RunResult, TimerToken};
use mftik_proto::wire::mftiko::mdctl::v1::InitPayload;
use mftik_proto::wire::mftiko::worker::v1::{self as wire, WorkerDown, WorkerUp, worker_up};
use mftik_rt::beat::BeatThread;
use mftik_rt::call::CallCtx;
use mftik_rt::clock::Clock;
use mftik_rt::ctl::CtlFd;
use mftik_rt::exit::exit_with;
use mftik_rt::frame::FrameWriter;
use mftik_rt::io::Io;
use mftik_rt::nats::NATS_URL_ENV;
use mftik_rt::reader::{ReadEvent, spawn_reader};
use mftik_rt::timers::{TimerKey, Timers};
use prost::Message;
use signal_hook::consts::SIGTERM;
use signal_hook::iterator::Signals;

use crate::core::Core;
use crate::log::Log;
use crate::worker::{Link, OUTBOX, SendReport, Shared, dial_nats, follow, publish};
use crate::{Config, Init, Source};

/// The MD worker's C5 contract.
const CONTRACT: &str = "mdctl.v1";
/// `Hello.contracts`, the same as the manifest's (§13.2).
const CONTRACTS: [&str; 3] = ["worker.v1", CONTRACT, "md.v1"];

const BACKOFF_MIN: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(30);
/// What is left in the outbox at the end gets this long.
const LAST_FLUSH: Duration = Duration::from_secs(1);

type Out = Arc<FrameWriter<CtlFd>>;

enum Event {
    Down(WorkerDown),
    Eof,
    Sigterm,
    Timer(TimerToken),
    InitReturned(Result<(), CallError>),
    RunReturned(RunResult),
    OnStopReturned,
}

/// What Init leaves for Run.
struct Ready<S> {
    source: Arc<S>,
    shared: Arc<Shared>,
    nats: Client,
    view_prefix: String,
}

/// Runs a worker under mftiko, or under `mftiko-conformance -plane md`. It
/// does not return: the process ends with PROTOCOL §5.3's exit code.
///
/// `open` builds the source, once, before anything is subscribed. Its error
/// ends the worker and is shown to the trader, so it must not quote a
/// credential.
pub fn run<S, F>(config: Config, open: F) -> !
where
    S: Source,
    F: FnOnce(Init) -> Result<S, String> + Send + 'static,
{
    let log = Log::new(&config.name, &config.release);
    // SAFETY: `run` is the worker's entry point and takes the control fd the
    // shim handed over, once.
    let ctl = match unsafe { CtlFd::from_env() } {
        Ok(ctl) => ctl,
        Err(err) => {
            log.warn("control fd", &err.to_string());
            exit_with::<CtlFd>(None, err.exit_code())
        }
    };
    let reading = ctl.try_clone();
    let out: Out = Arc::new(FrameWriter::new(ctl));
    let started = reading.and_then(|reading| {
        let (events, inbox) = mpsc::channel();
        watch_sigterm(events.clone())?;
        let io = Io::start()?;
        Ok((reading, events, inbox, io))
    });
    let (reading, events, inbox, io) = match started {
        Ok(parts) => parts,
        Err(err) => fatal(&out, &log, &err.to_string()),
    };
    let clock = Clock::new();
    let machine = Machine::new(c4::Config {
        kind: "conn".to_owned(),
        contract: CONTRACT.to_owned(),
        contracts: CONTRACTS.iter().map(|c| (*c).to_owned()).collect(),
        release: config.release.clone(),
        pid: std::process::id() as i32,
        init_carries_live: false,
    });
    let driver = Driver {
        machine,
        timers: Timers::new(io.clone(), clock),
        io,
        clock,
        out,
        events,
        beat: None,
        call: None,
        ready: Arc::new(Mutex::new(None)),
        open: Some(open),
        config,
        log,
    };
    match driver.serve(reading, inbox) {}
}

fn watch_sigterm(events: Sender<Event>) -> std::io::Result<()> {
    let mut signals = Signals::new([SIGTERM])?;
    std::thread::Builder::new()
        .name("mftik-signal".into())
        .spawn(move || {
            for _ in signals.forever() {
                let _ = events.send(Event::Sigterm);
            }
        })?;
    Ok(())
}

fn fatal(out: &Out, log: &Log, why: &str) -> ! {
    log.warn("the worker cannot go on", why);
    exit_with(Some(&**out), c4::EXIT_OTHER)
}

struct Driver<S, F> {
    machine: Machine,
    timers: Timers,
    io: Io,
    clock: Clock,
    out: Out,
    events: Sender<Event>,
    beat: Option<BeatThread>,
    /// The Init or Run in progress. [`Effect::Cancel`] ends it.
    call: Option<CallCtx>,
    ready: Arc<Mutex<Option<Ready<S>>>>,
    open: Option<F>,
    config: Config,
    log: Log,
}

impl<S, F> Driver<S, F>
where
    S: Source,
    F: FnOnce(Init) -> Result<S, String> + Send + 'static,
{
    fn serve(mut self, reading: CtlFd, inbox: Receiver<Event>) -> Infallible {
        let hello = self.machine.hello();
        self.perform(hello);
        let (events, log) = (self.events.clone(), self.log.clone());
        let reader = spawn_reader(reading, move |event| {
            let _ = events.send(match event {
                ReadEvent::Message(msg) => Event::Down(msg),
                ReadEvent::Eof => Event::Eof,
                ReadEvent::Failed(err) => {
                    log.warn("control fd", &err.to_string());
                    Event::Eof
                }
            });
        });
        if let Err(err) = reader {
            fatal(&self.out, &self.log, &err.to_string());
        }
        loop {
            let Ok(event) = inbox.recv() else {
                fatal(&self.out, &self.log, "c4 inbox closed");
            };
            let now = self.clock.now_ns();
            let machine = &mut self.machine;
            let effects = match event {
                Event::Down(msg) => machine.on_down(now, msg),
                Event::Eof => machine.on_eof(now),
                Event::Sigterm => machine.on_sigterm(now),
                Event::Timer(token) => machine.on_timer(now, token),
                // No OnStop budget of its own: OnStop only flushes.
                Event::InitReturned(result) => machine.init_returned(now, result, Duration::ZERO),
                Event::RunReturned(result) => machine.run_returned(now, result),
                Event::OnStopReturned => machine.on_stop_returned(now, Ok(())),
            };
            self.perform(effects);
        }
    }

    fn perform(&mut self, effects: Vec<Effect>) {
        for effect in effects {
            match effect {
                Effect::Send { msg, fatal: must } => {
                    if matches!(msg.msg, Some(worker_up::Msg::Exiting(_))) {
                        self.quiet();
                    }
                    if let Err(err) = self.out.send(&msg)
                        && must
                    {
                        fatal(&self.out, &self.log, &err.to_string());
                    }
                }
                Effect::StartBeat => match BeatThread::spawn(Arc::clone(&self.out)) {
                    Ok(beat) => self.beat = Some(beat),
                    Err(err) => fatal(&self.out, &self.log, &err.to_string()),
                },
                Effect::StopBeat => {
                    if let Some(beat) = &self.beat {
                        beat.stop();
                    }
                }
                Effect::CallInit {
                    payload,
                    deadline_ns,
                } => self.init(payload, deadline_ns),
                // Start has nothing to wait for: the Report says when the
                // venue is there (§13.3).
                Effect::CallStart { .. } => {
                    let effects = self.machine.start_returned(self.clock.now_ns(), Ok(()));
                    self.perform(effects);
                }
                Effect::CallRun => self.run(),
                Effect::CallLive { payload } => {
                    let shared = self.shared();
                    let result = match shared {
                        Some(shared) => shared.live(&payload).map_err(CallError::Failed),
                        None => Err(CallError::Failed("live before init".to_owned())),
                    };
                    let effects = self.machine.live_returned(self.clock.now_ns(), result);
                    self.perform(effects);
                }
                Effect::CallRelay { .. } => {}
                Effect::CallOnStop { .. } => self.on_stop(),
                Effect::Cancel => {
                    if let Some(call) = &self.call {
                        call.cancel();
                    }
                }
                Effect::ArmTimer {
                    token, deadline_ns, ..
                } => {
                    let events = self.events.clone();
                    self.timers.arm(TimerKey::C4, deadline_ns, move || {
                        let _ = events.send(Event::Timer(token));
                    });
                }
                Effect::Log(line) => self.log.info(&line),
                Effect::Exit(code) => exit_with(Some(&*self.out), code),
            }
        }
    }

    fn shared(&self) -> Option<Arc<Shared>> {
        let ready = self.ready.lock().unwrap_or_else(PoisonError::into_inner);
        ready.as_ref().map(|r| Arc::clone(&r.shared))
    }

    /// No Report after `Exiting` (§5.3).
    fn quiet(&self) {
        if let Some(shared) = self.shared() {
            shared.with(|core, _| core.set_reporting(false));
        }
    }

    fn init(&mut self, payload: Vec<u8>, deadline_ns: Option<i64>) {
        let call = CallCtx::new(&self.clock, deadline_ns);
        self.call = Some(call.clone());
        let Some(open) = self.open.take() else {
            return; // the machine asks once
        };
        let (events, ready) = (self.events.clone(), Arc::clone(&self.ready));
        let (config, log) = (self.config.clone(), self.log.clone());
        let (clock, out) = (self.clock, Arc::clone(&self.out));
        self.io.spawn(async move {
            let result = init(&payload, &call, config, clock, out, log, open).await;
            let _ = events.send(Event::InitReturned(result.map(|r| {
                *ready.lock().unwrap_or_else(PoisonError::into_inner) = Some(r);
            })));
        });
    }

    fn run(&mut self) {
        let call = CallCtx::background();
        self.call = Some(call.clone());
        let ready = self.ready.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(ready) = ready.as_ref() else {
            return;
        };
        ready.shared.with(|core, _| core.set_reporting(true));
        let judge = Arc::clone(&ready.source);
        let following = self.io.spawn(follow(
            Arc::clone(&ready.shared),
            ready.nats.clone(),
            ready.view_prefix.clone(),
            move |feed| {
                let judge = Arc::clone(&judge);
                let verdict = tokio::task::spawn_blocking(move || judge.accept(&feed));
                async move {
                    verdict
                        .await
                        .unwrap_or_else(|err| resume_unwind(err.into_panic()))
                }
            },
        ));
        let (source, shared) = (Arc::clone(&ready.source), Arc::clone(&ready.shared));
        let keeping = self.io.spawn(async move { keep(&*source, &shared).await });
        let events = self.events.clone();
        self.io.spawn(async move {
            let (stop_follow, stop_keep) = (following.abort_handle(), keeping.abort_handle());
            let result = tokio::select! {
                () = call.done() => RunResult::Returned,
                // Both run until aborted, so an end is a panic.
                _ = following => RunResult::Error("the worker panicked".to_owned()),
                _ = keeping => RunResult::Error("the source panicked".to_owned()),
            };
            stop_follow.abort();
            stop_keep.abort();
            let _ = events.send(Event::RunReturned(result));
        });
    }

    fn on_stop(&self) {
        let ready = self.ready.lock().unwrap_or_else(PoisonError::into_inner);
        let nats = ready.as_ref().map(|r| r.nats.clone());
        let events = self.events.clone();
        self.io.spawn(async move {
            if let Some(nats) = nats {
                let _ = tokio::time::timeout(LAST_FLUSH, nats.flush()).await;
            }
            let _ = events.send(Event::OnStopReturned);
        });
    }
}

async fn init<S, F>(
    payload: &[u8],
    call: &CallCtx,
    config: Config,
    clock: Clock,
    out: Out,
    log: Log,
    open: F,
) -> Result<Ready<S>, CallError>
where
    S: Source,
    F: FnOnce(Init) -> Result<S, String> + Send + 'static,
{
    let failed = |why: &str| CallError::Failed(why.to_owned());
    let payload = InitPayload::decode(payload).map_err(|_| failed("init payload"))?;
    let Some(creds) = payload.nats else {
        return Err(failed("init: nats is required"));
    };
    if payload.feed_prefix.is_empty() || payload.view_prefix.is_empty() {
        return Err(failed("init: feed_prefix and view_prefix are required"));
    }
    let url = std::env::var(NATS_URL_ENV).unwrap_or_default();
    if url.is_empty() {
        return Err(failed("MFTIKO_NATS_URL is empty"));
    }
    let given = Init {
        instance: payload.md_instance,
        params: payload.params,
        log: log.clone(),
    };
    // The author's code may block. This thread runs the timers.
    let source = tokio::task::spawn_blocking(move || open(given))
        .await
        .map_err(|_| failed("open panicked"))?
        .map_err(CallError::Failed)?;

    let report: SendReport = Box::new(move |report| {
        let report = wire::Report {
            contract: CONTRACT.to_owned(),
            payload: report.encode_to_vec(),
        };
        let msg = WorkerUp {
            msg: Some(worker_up::Msg::Report(report)),
        };
        out.send(&msg).map_err(|err| err.to_string())
    });
    let (tx, outbox) = tokio::sync::mpsc::channel(OUTBOX);
    let core = Core::new(payload.feed_prefix, payload.conn_epoch, config.tape);
    let shared = Shared::new(core, clock, tx, report, log.clone());
    let bus = Arc::clone(&shared);
    let on_bus: Arc<dyn Fn(bool) + Send + Sync> = Arc::new(move |up| {
        bus.log.info(if up {
            "nats connected"
        } else {
            "nats disconnected"
        });
        bus.with(|core, _| core.set_bus(up));
    });
    let dial = |timeout| {
        let (url, creds, name) = (url.clone(), creds.clone(), config.name.clone());
        let on_bus = Arc::clone(&on_bus);
        async move { dial_nats(&url, &creds, &name, timeout, on_bus).await }
    };
    let nats = mftik_rt::nats::connect(call, dial, &|line| log.info(line))
        .await
        .map_err(|_| CallError::Cancelled)?;
    tokio::spawn(publish(nats.clone(), outbox));
    Ok(Ready {
        source: Arc::new(source),
        shared,
        nats,
        view_prefix: payload.view_prefix,
    })
}

/// One connection after another, for as long as the worker runs.
async fn keep<S: Source>(source: &S, shared: &Arc<Shared>) -> Infallible {
    let mut wait = Duration::ZERO;
    loop {
        tokio::time::sleep(wait).await;
        let mut link = Link::dial(shared);
        let epoch = link.epoch();
        let result = source.connect(&mut link).await;
        let came_up = Link::hang_up(shared, epoch);
        wait = match came_up {
            true => Duration::ZERO,
            false => (wait * 2).clamp(BACKOFF_MIN, BACKOFF_MAX),
        };
        let why = result.err().unwrap_or_else(|| "closed".to_owned());
        shared.log.warn(
            "connection ended",
            &format!("conn_epoch {epoch}: {why}; next dial in {wait:?}"),
        );
    }
}
