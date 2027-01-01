//! One feed's tape: the recent events `md.view` pages through (PROTOCOL §7.1,
//! §13.6).

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use mftik_proto::wire::mftiko::md::v1::{Cursor, Gap, ViewRequest};

use crate::wire::{RawTapeEvent, RawTapePage};

/// Events of a page when the request says 0, and the most it may ask for.
pub(crate) const LIMIT_DEFAULT: usize = 1000;
pub(crate) const LIMIT_MAX: usize = 5000;

/// Where a page stops so that the reply stays under NATS's 1 MiB (E04-D039).
const PAGE_BYTES: usize = 900 << 10;
/// Cursor, time, and field headers of one event on the wire, rounded up.
const EVENT_OVERHEAD: usize = 48;

/// What a worker keeps. Whichever bound is reached first drops the oldest.
#[derive(Clone, Copy, Debug)]
pub struct TapeLimits {
    /// For each feed.
    pub window_ns: i64,
    /// For each feed.
    pub max_events: usize,
    /// For all feeds of the worker together, bookkeeping included.
    pub budget_bytes: usize,
}

impl Default for TapeLimits {
    /// 10 minutes and 100000 events for each feed, 256 MiB in all, as Go
    /// `sdk/md`.
    fn default() -> Self {
        Self {
            window_ns: 600 * 1_000_000_000,
            max_events: 100_000,
            budget_bytes: 256 << 20,
        }
    }
}

/// The bytes all tapes of a worker hold.
#[derive(Clone, Default)]
pub(crate) struct Usage(Arc<AtomicUsize>);

impl Usage {
    pub fn bytes(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }
}

struct Entry {
    at: (u64, u64),
    md_ts_ns: i64,
    event: Bytes,
}

/// An event's slot, and about what its allocation and `Bytes` header take. An
/// event is often smaller than that.
const SLOT: usize = size_of::<Entry>() + 48;

impl Entry {
    fn cost(&self) -> usize {
        self.event.len() + SLOT
    }
}

pub(crate) struct Tape {
    limits: TapeLimits,
    events: VecDeque<Entry>,
    usage: Usage,
    gaps: VecDeque<Gap>,
    /// When the connection that served the feed went away.
    down_ns: Option<i64>,
}

impl Tape {
    pub fn new(limits: TapeLimits, usage: Usage) -> Self {
        Self {
            limits,
            events: VecDeque::new(),
            usage,
            gaps: VecDeque::new(),
            down_ns: None,
        }
    }

    /// The feed stopped being served. A second call before [`Tape::up`] keeps
    /// the first time.
    pub fn down(&mut self, now_ns: i64) {
        self.down_ns.get_or_insert(now_ns);
    }

    /// The feed is served again: what was missed since [`Tape::down`] is a gap.
    pub fn up(&mut self, now_ns: i64) {
        let Some(start_ns) = self.down_ns.take() else {
            return;
        };
        self.gaps.push_back(Gap {
            start_ns,
            end_ns: now_ns,
            last: self.events.back().map(|e| cursor(e.at)),
            first: None,
        });
    }

    pub fn push(&mut self, at: (u64, u64), md_ts_ns: i64, event: Bytes) {
        if let Some(gap) = self.gaps.back_mut()
            && gap.first.is_none()
        {
            gap.first = Some(cursor(at));
        }
        let entry = Entry {
            at,
            md_ts_ns,
            event,
        };
        self.usage.0.fetch_add(entry.cost(), Ordering::Relaxed);
        self.events.push_back(entry);
        let oldest = md_ts_ns - self.limits.window_ns;
        while self.events.len() > self.limits.max_events
            || self.oldest_ns().is_some_and(|at| at < oldest)
        {
            self.drop_oldest();
        }
        while self.gaps.front().is_some_and(|gap| gap.end_ns < oldest) {
            self.gaps.pop_front();
        }
    }

    /// When the oldest event was published.
    pub fn oldest_ns(&self) -> Option<i64> {
        self.events.front().map(|e| e.md_ts_ns)
    }

    pub fn drop_oldest(&mut self) {
        if let Some(entry) = self.events.pop_front() {
            self.usage.0.fetch_sub(entry.cost(), Ordering::Relaxed);
        }
    }

    /// One page, newest first. `head` is the feed's newest cursor. `None` is a
    /// request with a limit over [`LIMIT_MAX`].
    pub fn page(&self, request: &ViewRequest, head: (u64, u64)) -> Option<RawTapePage> {
        let limit = match request.limit as usize {
            0 => LIMIT_DEFAULT,
            n if n > LIMIT_MAX => return None,
            n => n,
        };
        let before = request.before.map(|c| (c.conn_epoch, c.seq));
        let mut page = RawTapePage {
            head: Some(cursor(head)),
            ..RawTapePage::default()
        };
        let mut bytes = 0;
        for entry in self.events.iter().rev() {
            if before.is_some_and(|b| entry.at >= b) {
                continue;
            }
            if request.since_ns.is_some_and(|s| entry.md_ts_ns < s) {
                break;
            }
            bytes += entry.event.len() + EVENT_OVERHEAD;
            if page.events.len() == limit || (bytes > PAGE_BYTES && !page.events.is_empty()) {
                page.more = true;
                break;
            }
            page.events.push(RawTapeEvent {
                conn_epoch: entry.at.0,
                seq: entry.at.1,
                md_ts_ns: entry.md_ts_ns,
                event: entry.event.clone(),
            });
        }
        let last = page
            .events
            .last()
            .map(|e| (e.conn_epoch, e.seq, e.md_ts_ns));
        if let Some((conn_epoch, seq, oldest)) = last {
            if page.more {
                page.next = Some(Cursor { conn_epoch, seq });
            }
            page.gaps = self
                .gaps
                .iter()
                .filter(|gap| gap.end_ns >= oldest)
                .copied()
                .collect();
        }
        let first = self.events.front().map_or(0, |e| e.md_ts_ns);
        page.continuous_since_ns = self.gaps.back().map_or(first, |gap| first.max(gap.end_ns));
        Some(page)
    }
}

impl Drop for Tape {
    fn drop(&mut self) {
        let left = self.events.iter().map(Entry::cost).sum();
        self.usage.0.fetch_sub(left, Ordering::Relaxed);
    }
}

pub(crate) fn cursor((conn_epoch, seq): (u64, u64)) -> Cursor {
    Cursor { conn_epoch, seq }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tape(limits: TapeLimits, n: u64) -> Tape {
        let mut tape = Tape::new(limits, Usage::default());
        for seq in 1..=n {
            tape.push((1, seq), seq as i64 * 10, Bytes::from(vec![seq as u8; 4]));
        }
        tape
    }

    fn seqs(page: &RawTapePage) -> Vec<(u64, u64)> {
        page.events.iter().map(|e| (e.conn_epoch, e.seq)).collect()
    }

    fn ask(limit: u32, before: Option<(u64, u64)>, since_ns: Option<i64>) -> ViewRequest {
        ViewRequest {
            limit,
            before: before.map(cursor),
            since_ns,
        }
    }

    #[test]
    fn pages_run_newest_first_and_chain_by_next() {
        let tape = tape(TapeLimits::default(), 5);
        let first = tape.page(&ask(2, None, None), (1, 5)).expect("page");
        assert_eq!(seqs(&first), [(1, 5), (1, 4)]);
        assert_eq!(first.next, Some(cursor((1, 4))));
        let second = tape
            .page(&ask(2, Some((1, 4)), None), (1, 5))
            .expect("page");
        assert_eq!(seqs(&second), [(1, 3), (1, 2)]);
        let third = tape
            .page(&ask(2, Some((1, 2)), None), (1, 5))
            .expect("page");
        assert_eq!(
            (seqs(&third), third.more, third.next),
            (vec![(1, 1)], false, None)
        );
    }

    #[test]
    fn since_is_inclusive_and_a_limit_over_the_maximum_is_refused() {
        let tape = tape(TapeLimits::default(), 5);
        let page = tape.page(&ask(0, None, Some(40)), (1, 5)).expect("page");
        assert_eq!((seqs(&page), page.more), (vec![(1, 5), (1, 4)], false));
        assert!(tape.page(&ask(5001, None, None), (1, 5)).is_none());
    }

    #[test]
    fn each_bound_drops_the_oldest() {
        let base = TapeLimits::default();
        for limits in [
            TapeLimits {
                max_events: 3,
                ..base
            },
            TapeLimits {
                window_ns: 20,
                ..base
            },
        ] {
            let tape = tape(limits, 5);
            let page = tape.page(&ask(0, None, None), (1, 5)).expect("page");
            assert_eq!(seqs(&page), [(1, 5), (1, 4), (1, 3)], "{limits:?}");
            assert_eq!(page.continuous_since_ns, 30);
        }
    }

    #[test]
    fn usage_follows_every_way_an_event_leaves() {
        let usage = Usage::default();
        let limits = TapeLimits {
            max_events: 2,
            ..TapeLimits::default()
        };
        let mut tape = Tape::new(limits, usage.clone());
        for seq in 1..=3 {
            tape.push((1, seq), 0, Bytes::from_static(b"1234"));
        }
        assert_eq!(usage.bytes(), 2 * (4 + SLOT));
        tape.drop_oldest();
        assert_eq!(usage.bytes(), 4 + SLOT);
        drop(tape);
        assert_eq!(usage.bytes(), 0);
    }

    #[test]
    fn a_lost_connection_is_a_gap_and_moves_continuous_since() {
        let mut tape = tape(TapeLimits::default(), 2);
        tape.down(25);
        tape.down(27);
        tape.up(30);
        let page = tape.page(&ask(0, None, None), (2, 0)).expect("page");
        assert_eq!((page.continuous_since_ns, page.gaps.len()), (30, 1));
        assert_eq!(page.gaps[0].first, None, "nothing published since");
        tape.push((2, 1), 40, Bytes::new());
        let page = tape.page(&ask(0, None, None), (2, 1)).expect("page");
        assert_eq!(seqs(&page), [(2, 1), (1, 2), (1, 1)]);
        let gap = &page.gaps[0];
        assert_eq!((gap.start_ns, gap.end_ns), (25, 30));
        assert_eq!(
            (gap.last, gap.first),
            (Some(cursor((1, 2))), Some(cursor((2, 1))))
        );
        let newest = tape.page(&ask(1, None, None), (2, 1)).expect("page");
        assert!(newest.gaps.is_empty(), "the gap is outside this page");
    }

    #[test]
    fn a_page_stops_before_the_nats_limit() {
        let mut tape = Tape::new(TapeLimits::default(), Usage::default());
        for seq in 1..=5000 {
            tape.push((1, seq), seq as i64, Bytes::from(vec![0; 400]));
        }
        let page = tape.page(&ask(5000, None, None), (1, 5000)).expect("page");
        assert!(page.more && page.events.len() < 5000);
        assert!(prost::Message::encoded_len(&page) < 1 << 20);
    }
}
