//! One symbol's depth, from MEXC's increments and REST snapshots to what goes
//! into the book. No IO.
//!
//! What MEXC sends (checked against the live venue on 2027-01-01):
//!
//! - an increment covers the versions `from..=to`, and the next one starts at
//!   `to + 1`;
//! - quantities are absolute, and 0 deletes the level;
//! - `GET /api/v3/depth` can lag the stream by a few hundred versions, so the
//!   first snapshot after subscribing is often too old to join the increments
//!   and has to be asked for again;
//! - a snapshot has at most [`SIDE_CAP`] levels a side, whatever `limit` says.

use std::collections::{BTreeMap, VecDeque};

use mftik_md::{Level, Top};

/// Most levels a side in a snapshot.
pub const SIDE_CAP: usize = 2000;
/// Increments held while a snapshot is on its way. Past it they start over.
const HOLD: usize = 10_000;

#[derive(Clone, Debug, PartialEq)]
pub struct Diff {
    pub from: u64,
    pub to: u64,
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
    pub exch_ts_ns: i64,
}

/// Best first, as the venue sends it.
#[derive(Clone, Debug, PartialEq)]
pub struct Snapshot {
    pub id: u64,
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
    pub exch_ts_ns: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Step {
    Nothing,
    /// Get a snapshot and hand it to [`Depth::on_snapshot`].
    Fetch,
    /// An increment is missing: the book is wrong. Get a snapshot.
    Lost,
    /// Put this increment into the book.
    Apply(Diff),
    /// Replace the book.
    Reset(Snapshot),
}

/// The far ends of a truncated snapshot, half way out: past them the book
/// would run into levels the snapshot did not have.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Edge {
    bid: Option<f64>,
    ask: Option<f64>,
}

impl Edge {
    fn of(snapshot: &Snapshot) -> Self {
        let half = |side: &[Level]| {
            let (first, last) = (side.first()?, side.last()?);
            (side.len() >= SIDE_CAP).then_some((first.price + last.price) / 2.0)
        };
        Self {
            bid: half(&snapshot.bids),
            ask: half(&snapshot.asks),
        }
    }

    fn passed(&self, top: Top) -> bool {
        let below = self.bid.zip(top.bid).is_some_and(|(edge, bid)| bid < edge);
        let above = self.ask.zip(top.ask).is_some_and(|(edge, ask)| ask > edge);
        below || above
    }
}

#[derive(Debug, Default)]
pub struct Depth {
    /// The last version in the book. `None` is not in sync.
    version: Option<u64>,
    /// A snapshot is on its way; the increments since are in `held`.
    fetching: bool,
    held: VecDeque<Diff>,
    edge: Edge,
}

impl Depth {
    pub fn on_diff(&mut self, diff: Diff) -> Step {
        if let Some(version) = self.version {
            if diff.to <= version {
                return Step::Nothing;
            }
            if diff.from > version + 1 {
                self.restart();
                self.held.push_back(diff);
                return Step::Lost;
            }
            self.version = Some(diff.to);
            if self.fetching {
                self.hold(diff.clone());
            }
            return Step::Apply(diff);
        }
        self.hold(diff);
        if std::mem::replace(&mut self.fetching, true) {
            Step::Nothing
        } else {
            Step::Fetch
        }
    }

    /// Increments in `held` join up; one that does not starts it over.
    fn hold(&mut self, diff: Diff) {
        if self.held.len() >= HOLD || self.held.back().is_some_and(|last| diff.from > last.to + 1) {
            self.held.clear();
        }
        self.held.push_back(diff);
    }

    /// The snapshot asked for, `None` when it could not be had.
    pub fn on_snapshot(&mut self, snapshot: Option<Snapshot>) -> Step {
        if !self.fetching {
            return Step::Nothing;
        }
        let Some(mut snapshot) = snapshot else {
            return Step::Fetch;
        };
        // Without an increment there is nothing to join it to yet; with one
        // that starts later, the snapshot is too old.
        if self
            .held
            .front()
            .is_none_or(|first| first.from > snapshot.id + 1)
        {
            return Step::Fetch;
        }
        self.edge = Edge::of(&snapshot);
        let held = std::mem::take(&mut self.held);
        fold(&mut snapshot, held);
        self.fetching = false;
        self.version = Some(snapshot.id);
        Step::Reset(snapshot)
    }

    /// The book after an update. Asks for a new snapshot when the price has
    /// run half way to where the last one ended. The book goes on meanwhile.
    pub fn on_top(&mut self, top: Top) -> Step {
        if self.fetching || self.version.is_none() || !self.edge.passed(top) {
            return Step::Nothing;
        }
        self.fetching = true;
        Step::Fetch
    }

    /// The book was refused, or is gone: start over with a snapshot.
    pub fn restart(&mut self) {
        *self = Self {
            fetching: true,
            ..Self::default()
        };
    }
}

/// Puts the increments after the snapshot into it, so that the book never
/// steps back behind what was published already.
fn fold(snapshot: &mut Snapshot, held: VecDeque<Diff>) {
    let side = |levels: &mut Vec<Level>| -> BTreeMap<u64, f64> {
        let levels = std::mem::take(levels).into_iter();
        levels.map(|l| (l.price.to_bits(), l.size)).collect()
    };
    let (mut bids, mut asks) = (side(&mut snapshot.bids), side(&mut snapshot.asks));
    let id = snapshot.id;
    for diff in held.into_iter().filter(|d| d.to > id) {
        for (into, levels) in [(&mut bids, &diff.bids), (&mut asks, &diff.asks)] {
            into.extend(levels.iter().map(|l| (l.price.to_bits(), l.size)));
        }
        (snapshot.id, snapshot.exch_ts_ns) = (diff.to, diff.exch_ts_ns);
    }
    // The bits of positive numbers sort as the numbers do.
    let level = |(bits, size): (u64, f64)| Level {
        price: f64::from_bits(bits),
        size,
    };
    let there = |l: &Level| l.size != 0.0;
    snapshot.bids = bids.into_iter().rev().map(level).filter(there).collect();
    snapshot.asks = asks.into_iter().map(level).filter(there).collect();
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lv(price: f64, size: f64) -> Level {
        Level { price, size }
    }

    fn diff(from: u64, to: u64, bid: (f64, f64)) -> Diff {
        Diff {
            from,
            to,
            bids: vec![lv(bid.0, bid.1)],
            asks: vec![],
            exch_ts_ns: to as i64,
        }
    }

    fn snapshot(id: u64) -> Snapshot {
        Snapshot {
            id,
            bids: vec![lv(99.0, 1.0), lv(98.0, 1.0)],
            asks: vec![lv(101.0, 1.0)],
            exch_ts_ns: 1,
        }
    }

    #[test]
    fn a_snapshot_older_than_the_stream_is_asked_for_again() {
        // The numbers of the first probe of the live venue.
        let mut depth = Depth::default();
        let first = diff(90753655432, 90753655439, (99.0, 2.0));
        assert_eq!(depth.on_diff(first), Step::Fetch);
        assert_eq!(depth.on_snapshot(Some(snapshot(90753655375))), Step::Fetch);
        let next = diff(90753655440, 90753655450, (98.0, 0.0));
        assert_eq!(depth.on_diff(next), Step::Nothing, "one is on its way");
        assert_eq!(depth.on_snapshot(None), Step::Fetch);
        let Step::Reset(book) = depth.on_snapshot(Some(snapshot(90753655441))) else {
            panic!("no reset");
        };
        assert_eq!(book.bids, [lv(99.0, 1.0)], "only what came after it");
        assert_eq!((book.id, book.exch_ts_ns), (90753655450, 90753655450));
    }

    #[test]
    fn a_snapshot_just_before_the_first_increment_joins() {
        let mut depth = Depth::default();
        depth.on_diff(diff(11, 12, (99.5, 3.0)));
        let Step::Reset(book) = depth.on_snapshot(Some(snapshot(10))) else {
            panic!("no reset");
        };
        assert_eq!(book.bids, [lv(99.5, 3.0), lv(99.0, 1.0), lv(98.0, 1.0)]);
    }

    #[test]
    fn a_snapshot_newer_than_everything_held_waits_for_the_stream() {
        let mut depth = Depth::default();
        depth.on_diff(diff(11, 12, (99.5, 3.0)));
        let Step::Reset(book) = depth.on_snapshot(Some(snapshot(20))) else {
            panic!("no reset");
        };
        assert_eq!((book.id, book.bids.len()), (20, 2));
        assert_eq!(depth.on_diff(diff(13, 20, (1.0, 1.0))), Step::Nothing);
        // It covers the snapshot's version and more: quantities are absolute.
        let over = diff(19, 21, (1.0, 1.0));
        assert_eq!(depth.on_diff(over.clone()), Step::Apply(over));
    }

    #[test]
    fn a_missing_increment_starts_over() {
        let mut depth = Depth::default();
        depth.on_diff(diff(11, 12, (99.5, 3.0)));
        depth.on_snapshot(Some(snapshot(12)));
        let next = diff(13, 14, (1.0, 1.0));
        assert_eq!(depth.on_diff(next.clone()), Step::Apply(next));
        assert_eq!(depth.on_diff(diff(16, 17, (1.0, 1.0))), Step::Lost);
        assert_eq!(depth.on_diff(diff(18, 19, (1.0, 1.0))), Step::Nothing);
        assert!(matches!(
            depth.on_snapshot(Some(snapshot(15))),
            Step::Reset(_)
        ));
    }

    #[test]
    fn a_hole_while_waiting_drops_what_came_before_it() {
        let mut depth = Depth::default();
        depth.on_diff(diff(11, 12, (99.5, 3.0)));
        depth.on_diff(diff(20, 21, (99.5, 3.0)));
        assert_eq!(depth.on_snapshot(Some(snapshot(12))), Step::Fetch);
        assert!(matches!(
            depth.on_snapshot(Some(snapshot(19))),
            Step::Reset(_)
        ));
    }

    #[test]
    fn running_off_a_truncated_snapshot_fetches_while_the_book_goes_on() {
        let mut depth = Depth::default();
        depth.on_diff(diff(1, 1, (100.0, 1.0)));
        let far: Vec<Level> = (0..SIDE_CAP).map(|i| lv(3000.0 - i as f64, 1.0)).collect();
        let asks = vec![lv(3001.0, 1.0)];
        depth.on_snapshot(Some(Snapshot {
            id: 1,
            bids: far,
            asks,
            exch_ts_ns: 0,
        }));
        let top = |bid, ask| Top {
            bid: Some(bid),
            ask: Some(ask),
        };
        // The bids end at 1001, so half way is 2000.5. The asks were complete.
        assert_eq!(depth.on_top(top(2001.0, 9e9)), Step::Nothing);
        assert_eq!(depth.on_top(top(2000.0, 2001.0)), Step::Fetch);
        assert_eq!(depth.on_top(top(1999.0, 2001.0)), Step::Nothing, "once");
        let next = diff(2, 3, (1.0, 7.0));
        assert_eq!(depth.on_diff(next.clone()), Step::Apply(next));
        let Step::Reset(book) = depth.on_snapshot(Some(snapshot(2))) else {
            panic!("no reset");
        };
        assert_eq!(book.id, 3, "not behind what was published");
        assert!(book.bids.contains(&lv(1.0, 7.0)));
    }
}
