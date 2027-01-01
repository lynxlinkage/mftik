//! A library for writing an MD worker: a program that brings market data of
//! your own to mftiko strategies (mftiko PROTOCOL §13). The Rust counterpart
//! of mftiko's Go `sdk/md`. The protocol is the contract; this crate is
//! optional.
//!
//! The author writes a [`Source`]: which feeds it can serve, and one
//! connection to the venue that dials, subscribes, and decodes. [`run`] does
//! the rest of §13: C4 on fd 3, `mdctl.v1`, NATS, SYM, `conn_epoch` and `seq`,
//! the envelope, the UID, tapes, books, and `md.view`.
//!
//! ```no_run
//! use mftik_md::{Config, Feed, Init, Link, Source};
//!
//! struct Mine;
//!
//! impl Source for Mine {
//!     fn accept(&self, feed: &Feed) -> Result<(), String> {
//!         match feed.topic.as_str() {
//!             "trade" => Ok(()),
//!             _ => Err("unsupported topic".into()),
//!         }
//!     }
//!
//!     async fn connect(&self, link: &mut Link) -> Result<(), String> {
//!         // Dial the venue here.
//!         link.up();
//!         for feed in link.feeds() {
//!             // Subscribe, and when the venue says yes:
//!             link.subscribed(&feed);
//!         }
//!         // Read, decode, link.send(…), until the connection is gone.
//!         Err("closed by the venue".into())
//!     }
//! }
//!
//! fn main() {
//!     mftik_md::run(Config::new("my-md", env!("CARGO_PKG_VERSION")), |_: Init| Ok(Mine))
//! }
//! ```
//!
//! Check a worker with `mftiko-conformance -plane md` before a strategy uses
//! it. A worker has one connection at a time: replacing one without a gap, as
//! Go's `Link.Take` does, is not here.

mod core;
mod log;
mod serve;
mod tape;
mod wire;
mod worker;

use std::fmt;
use std::future::Future;

/// The user guide, `docs/rust/md.md`. `cargo test --doc` compiles its Rust
/// fences, as it does `mftik-rt`'s pages (E08-D008).
#[cfg(doctest)]
#[doc = include_str!("../../../docs/rust/md.md")]
mod user_docs {}

pub use mftik_core::book::Level;
pub use mftik_core::symbol::{Category, Info, UniversalTicker};
pub use mftik_proto::wire::mftiko::common::v1::Side;
pub use mftik_proto::wire::mftiko::md::v1 as event;
pub use mftik_rt::log::{Field, Level as LogLevel, Value};

pub use crate::core::{BookError, Feed, TOPIC_BOOK, Top};
pub use crate::log::Log;
pub use crate::serve::run;
pub use crate::tape::TapeLimits;
pub use crate::worker::Link;

/// One origin of market data.
pub trait Source: Send + Sync + 'static {
    /// Whether this source can serve `feed`, from its topic and its
    /// instrument. Asked once, when the feed comes onto the list or its
    /// `exch_ticker` changes. An error is final for the sessions that asked:
    /// it is for "this venue has no such topic", never for "not connected
    /// yet". It is not called on the thread that serves NATS, but the next
    /// feed waits for the answer.
    fn accept(&self, feed: &Feed) -> Result<(), String>;

    /// One connection to the venue: dial, call [`Link::up`], serve
    /// [`Link::feeds`], and return when the connection is gone. [`run`] calls
    /// it again with the next conn_epoch: at once after a connection that came
    /// up, otherwise after 1 s, doubling up to 30 s. The error is logged, so
    /// it must not carry a credential.
    fn connect(&self, link: &mut Link) -> impl Future<Output = Result<(), String>> + Send;
}

/// The worker around a source.
#[derive(Clone, Debug)]
pub struct Config {
    /// The component in the log.
    pub name: String,
    /// Your version, which the platform shows.
    pub release: String,
    pub tape: TapeLimits,
}

impl Config {
    pub fn new(name: impl Into<String>, release: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            release: release.into(),
            tape: TapeLimits::default(),
        }
    }
}

/// What a session declared for this source.
#[derive(Clone)]
pub struct Init {
    pub instance: String,
    /// `sources[].params`, a JSON object, or empty. An API key of the venue is
    /// in here, in the clear (E24-D033).
    pub params: Vec<u8>,
    pub log: Log,
}

/// Leaves the params out: they can hold a key.
impl fmt::Debug for Init {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Init")
            .field("instance", &self.instance)
            .field("params_len", &self.params.len())
            .finish_non_exhaustive()
    }
}
