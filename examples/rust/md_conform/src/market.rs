//! The made-up venue: a random walk with a book of ten levels a side. No IO
//! and no clock, and the same seed gives the same market.

use std::collections::BTreeMap;

use mftik_md::{Level, Side};

/// Levels on each side.
pub const DEPTH: i64 = 10;
const START: i64 = 1_000_000;

/// One increment, as a venue sends it: `id` is one more than the last, a level
/// is its new size, and 0 deletes it.
#[derive(Clone, Debug, PartialEq)]
pub struct Update {
    pub id: u64,
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Deal {
    pub id: u64,
    pub price: f64,
    pub qty: f64,
    pub side: Side,
}

/// Prices are in ticks and sizes in hundredths, so a level compares exactly.
pub struct Market {
    tick: f64,
    random: u64,
    mid: i64,
    id: u64,
    deals: u64,
    bids: BTreeMap<i64, u32>,
    asks: BTreeMap<i64, u32>,
}

impl Market {
    pub fn new(tick: f64, seed: u64) -> Self {
        let mut market = Self {
            tick,
            random: seed | 1,
            mid: START,
            id: 0,
            deals: 0,
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
        };
        market.step();
        market
    }

    /// The mid moves by at most one tick, and some sizes change.
    pub fn step(&mut self) -> Update {
        self.mid = (self.mid + self.below(3) as i64 - 1).max(DEPTH + 1);
        self.id += 1;
        let (mid, bids, asks) = (self.mid, self.bids.clone(), self.asks.clone());
        Update {
            id: self.id,
            bids: self.requote(bids, mid - DEPTH, mid - 1, true),
            asks: self.requote(asks, mid + 1, mid + DEPTH, false),
        }
    }

    /// Makes one side `low..=high` and returns what changed.
    fn requote(&mut self, old: BTreeMap<i64, u32>, low: i64, high: i64, bid: bool) -> Vec<Level> {
        let touched = low + self.below(DEPTH as u64) as i64;
        let mut new = BTreeMap::new();
        for price in low..=high {
            let size = match old.get(&price) {
                Some(size) if price != touched => *size,
                _ => 1 + self.below(1000) as u32,
            };
            new.insert(price, size);
        }
        let gone = old.keys().filter(|price| !new.contains_key(price));
        let mut changed: Vec<Level> = gone.map(|price| self.level(*price, 0)).collect();
        for (price, size) in &new {
            if old.get(price) != Some(size) {
                changed.push(self.level(*price, *size));
            }
        }
        *(if bid { &mut self.bids } else { &mut self.asks }) = new;
        changed
    }

    /// The whole book, and the id of the last update in it.
    pub fn snapshot(&self) -> Update {
        let all =
            |side: &BTreeMap<i64, u32>| side.iter().map(|(p, s)| self.level(*p, *s)).collect();
        Update {
            id: self.id,
            bids: all(&self.bids),
            asks: all(&self.asks),
        }
    }

    /// The best bid and the best ask.
    pub fn best(&self) -> (Level, Level) {
        let (bid, bid_size) = self.bids.last_key_value().expect("DEPTH bids");
        let (ask, ask_size) = self.asks.first_key_value().expect("DEPTH asks");
        (self.level(*bid, *bid_size), self.level(*ask, *ask_size))
    }

    /// A taker takes from the best price, on two steps out of three.
    pub fn deal(&mut self) -> Option<Deal> {
        let (bid, ask) = self.best();
        let (best, side) = match self.below(3) {
            0 => return None,
            1 => (ask, Side::Buy),
            _ => (bid, Side::Sell),
        };
        self.deals += 1;
        Some(Deal {
            id: self.deals,
            price: best.price,
            qty: best.size,
            side,
        })
    }

    fn level(&self, price: i64, size: u32) -> Level {
        Level {
            price: price as f64 * self.tick,
            size: f64::from(size) / 100.0,
        }
    }

    /// xorshift64: a number below `n`.
    fn below(&mut self, n: u64) -> u64 {
        self.random ^= self.random << 13;
        self.random ^= self.random >> 7;
        self.random ^= self.random << 17;
        self.random % n
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn apply(side: &mut BTreeMap<i64, f64>, levels: &[Level]) {
        for level in levels {
            let price = (level.price / 0.01).round() as i64;
            if level.size == 0.0 {
                assert!(side.remove(&price).is_some(), "{price} was not there");
            } else {
                side.insert(price, level.size);
            }
        }
    }

    #[test]
    fn the_updates_add_up_to_the_snapshot() {
        let mut market = Market::new(0.01, 7);
        let (mut bids, mut asks) = (BTreeMap::new(), BTreeMap::new());
        let first = market.snapshot();
        apply(&mut bids, &first.bids);
        apply(&mut asks, &first.asks);
        let mut id = first.id;
        for _ in 0..5000 {
            let update = market.step();
            assert_eq!(update.id, id + 1);
            id = update.id;
            apply(&mut bids, &update.bids);
            apply(&mut asks, &update.asks);
            let (mut whole_bids, mut whole_asks) = (BTreeMap::new(), BTreeMap::new());
            let whole = market.snapshot();
            apply(&mut whole_bids, &whole.bids);
            apply(&mut whole_asks, &whole.asks);
            assert_eq!((&bids, &asks), (&whole_bids, &whole_asks));
            assert_eq!((bids.len(), asks.len()), (DEPTH as usize, DEPTH as usize));
            assert!(bids.last_key_value() < asks.first_key_value());
        }
    }

    #[test]
    fn a_deal_is_at_the_best_price() {
        let mut market = Market::new(0.5, 3);
        let mut sides = [0, 0];
        for _ in 0..1000 {
            market.step();
            let (bid, ask) = market.best();
            let Some(deal) = market.deal() else { continue };
            let buy = deal.side == Side::Buy;
            assert_eq!(deal.price, if buy { ask.price } else { bid.price });
            assert!(deal.qty > 0.0);
            sides[usize::from(buy)] += 1;
        }
        assert!(sides[0] > 200 && sides[1] > 200, "{sides:?}");
    }
}
