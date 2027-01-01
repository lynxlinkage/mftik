use mftik_core::symbol::{Category, Filters, PRICE_TICK, Status};
use mftik_proto::wire::mftiko::md::v1::{BestQuote, Trade, ViewReply, view_reply};
use mftik_proto::wire::mftiko::mdctl::v1::AtomAssignment;

use super::*;
use crate::wire::ENVELOPE;

const TICKER: &str = "Mexc_Spot_BTCUSDT";
const TRADE: &str = "trade.Mexc_Spot_BTCUSDT";
const BOOK: &str = "orderbook_delta.Mexc_Spot_BTCUSDT";

fn info(uid: u32, status: Status) -> Info {
    Info {
        uid,
        ticker: UniversalTicker {
            venue: "Mexc".into(),
            category: Category::Spot,
            symbol: "BTCUSDT".into(),
        },
        exch_ticker: "BTCUSDT".into(),
        base: "BTC".into(),
        quote: "USDT".into(),
        contract_size: 0.0,
        contract_value_ccy: "BTC".into(),
        price_ccy: "USDT".into(),
        settle: String::new(),
        expiry_ns: 0,
        strike: 0.0,
        option_type: String::new(),
        status,
        filters: Filters::from([(PRICE_TICK.to_owned(), 0.01)]),
        updated_at_ns: 0,
    }
}

fn desired(seq: u64, feeds: &[&str]) -> Desired {
    Desired {
        version: Some(Version { epoch: 1, seq }),
        atoms: vec![AtomAssignment {
            feeds: feeds.iter().map(|f| (*f).to_owned()).collect(),
            ..AtomAssignment::default()
        }],
    }
}

/// On the list, resolved, accepted, and with its responder, before any dial.
fn listed(feeds: &[&str]) -> Core {
    let mut core = Core::new("md.v1.f.tw.src".into(), 41, TapeLimits::default());
    core.set_reporting(true);
    core.want(desired(1, feeds));
    for ticker in core.take_stale() {
        core.set_row(&ticker, Some(info(7, Status::Tradable)), 0);
    }
    for feed in core.unasked() {
        core.admit(feed, Ok(()));
    }
    for key in core.viewable() {
        core.set_viewed(&key);
    }
    core
}

fn live(feeds: &[&str]) -> Core {
    let mut core = listed(feeds);
    let epoch = core.dial();
    core.up(epoch);
    for key in feeds {
        core.subscribed(epoch, key, 0);
    }
    core.take_out();
    core
}

fn trade(id: &str) -> feed_event::Event {
    feed_event::Event::Trade(Trade {
        trade_id: id.into(),
        price: 1.0,
        qty: 1.0,
        ..Trade::default()
    })
}

fn lv(price: f64, size: f64) -> Level {
    Level { price, size }
}

fn state(core: &Core, feed: &str) -> (FeedState, String) {
    core.status(feed)
}

fn published(core: &mut Core) -> Vec<(u64, u64, FeedEvent)> {
    let field = |msg: &[u8], at: usize| u64::from_le_bytes(msg[at..at + 8].try_into().unwrap());
    core.take_out()
        .into_iter()
        .filter_map(|out| match out {
            Out::Publish { payload, .. } => Some((
                field(&payload, 16),
                field(&payload, 24),
                FeedEvent::decode(&payload[ENVELOPE..]).unwrap(),
            )),
            Out::Report(_) => None,
        })
        .collect()
}

fn last_report(core: &mut Core) -> Option<Report> {
    core.take_out()
        .into_iter()
        .filter_map(|out| match out {
            Out::Report(report) => Some(report),
            Out::Publish { .. } => None,
        })
        .next_back()
}

#[test]
fn the_number_is_reported_before_the_dial_and_given_back_when_it_fails() {
    let mut core = listed(&[TRADE]);
    assert_eq!(core.dial(), 42);
    let report = last_report(&mut core).expect("report");
    assert_eq!(
        (report.conn_epoch, report.state()),
        (42, ConnState::Connecting)
    );
    assert!(!core.down(42, 0), "it never came up");
    assert_eq!(core.dial(), 42, "the number was not used");
    core.up(42);
    assert!(core.down(42, 0));
    assert_eq!(core.dial(), 43);
}

#[test]
fn a_report_goes_out_only_when_it_changed_and_never_for_an_event() {
    let mut core = live(&[TRADE]);
    assert_eq!(last_report(&mut core), None);
    core.send(42, TRADE, trade("a"), 1);
    core.subscribed(42, TRADE, 2);
    assert!(
        core.take_out()
            .iter()
            .all(|o| matches!(o, Out::Publish { .. }))
    );
    core.set_bus(false);
    assert_eq!(last_report(&mut core).expect("report").bus_up, Some(false));
    core.set_reporting(false);
    core.set_bus(true);
    assert_eq!(last_report(&mut core), None, "none after Exiting");
}

#[test]
fn seq_runs_from_one_on_each_connection_and_survives_leaving_the_list() {
    let mut core = live(&[TRADE, BOOK]);
    core.send(42, TRADE, trade("a"), 1);
    core.want(desired(2, &[BOOK]));
    assert_eq!(core.send(42, TRADE, trade("b"), 2), None, "off the list");
    core.want(desired(1, &[TRADE]));
    assert_eq!(core.names, [BOOK], "an older list is ignored");
    core.want(desired(3, &[TRADE, BOOK]));
    core.take_stale();
    let feed = core.unasked().remove(0);
    core.admit(feed, Ok(()));
    assert_eq!(core.send(42, TRADE, trade("c"), 3), Some((42, 2)));
    core.down(42, 4);
    assert_eq!(
        core.send(42, TRADE, trade("d"), 5),
        None,
        "the old connection"
    );
    core.dial();
    core.up(43);
    assert_eq!(core.send(43, TRADE, trade("e"), 6), Some((43, 1)));
    let sent: Vec<_> = published(&mut core).iter().map(|m| (m.0, m.1)).collect();
    assert_eq!(sent, [(42, 1), (42, 2), (43, 1)]);
}

#[test]
fn each_feed_says_what_it_waits_for() {
    let mut core = Core::new("p".into(), 0, TapeLimits::default());
    core.want(desired(1, &[TRADE, "nope"]));
    assert_eq!(state(&core, "nope").0, FeedState::Rejected);
    assert_eq!(
        state(&core, TRADE),
        (FeedState::Pending, "sym has not answered".into())
    );
    assert_eq!(core.take_stale(), [TICKER]);
    core.set_row(TICKER, None, 0);
    assert_eq!(
        state(&core, TRADE),
        (FeedState::Rejected, "not listed".into())
    );
    core.set_row(TICKER, Some(info(7, Status::Tradable)), 0);
    let feed = core.unasked().remove(0);
    core.admit(feed.clone(), Err(String::new()));
    assert_eq!(
        state(&core, TRADE),
        (FeedState::Rejected, "refused".into()),
        "never empty"
    );
    assert!(core.feeds().is_empty());
    core.admit(feed, Ok(()));
    core.set_viewed(TRADE);
    assert_eq!(state(&core, TRADE).1, "connecting");
    core.dial();
    core.up(1);
    assert_eq!(state(&core, TRADE).1, "not subscribed yet");
    core.waiting(1, TRADE, "venue said no".into(), 0);
    assert_eq!(
        state(&core, TRADE),
        (FeedState::Pending, "venue said no".into())
    );
    core.subscribed(1, TRADE, 0);
    assert_eq!(state(&core, TRADE).0, FeedState::Subscribed);
}

#[test]
fn a_halt_stops_the_feed_and_the_book_has_to_start_over() {
    let mut core = live(&[BOOK]);
    core.reset_book(42, BOOK, &[lv(1.0, 1.0)], &[lv(2.0, 1.0)], 0, 1)
        .expect("reset");
    core.set_row(TICKER, Some(info(7, Status::Halted)), 2);
    assert_eq!(state(&core, BOOK), (FeedState::Pending, "HALTED".into()));
    assert!(core.feeds().is_empty());
    let apply = |core: &mut Core| core.apply_book(42, BOOK, &[lv(1.0, 2.0)], &[], 0, 3);
    assert_eq!(apply(&mut core), Err(BookError::NotServed));
    core.set_row(TICKER, Some(info(7, Status::Tradable)), 4);
    assert_eq!(core.feeds().len(), 1);
    assert_eq!(apply(&mut core), Err(BookError::NotSynced));
}

#[test]
fn a_relist_keeps_the_subscription_and_carries_the_new_uid() {
    let mut core = live(&[TRADE, BOOK]);
    core.reset_book(42, BOOK, &[lv(1.0, 1.0)], &[lv(2.0, 1.0)], 0, 1)
        .expect("reset");
    core.set_row(TICKER, Some(info(8, Status::Tradable)), 2);
    core.send(42, TRADE, trade("a"), 3);
    assert_eq!(published(&mut core).last().unwrap().2.uid, 8);
    assert_eq!(state(&core, TRADE).0, FeedState::Subscribed);
    let reply = ViewReply::decode(core.view(BOOK, &[]).unwrap()).unwrap();
    let Some(view_reply::Result::Book(book)) = reply.result else {
        panic!("no book");
    };
    assert_eq!(book.uid, 8);
}

#[test]
fn a_book_publishes_what_it_got_and_answers_from_the_result() {
    let mut core = live(&[BOOK]);
    let bids = [lv(99.98, 1.0), lv(99.99, 2.0), lv(99.97, 0.0)];
    core.reset_book(42, BOOK, &bids, &[lv(100.0, 3.0)], 5, 10)
        .expect("reset");
    // 99.99000000000001 is the same tick as 99.99 (§13.7).
    core.apply_book(
        42,
        BOOK,
        &[lv(99.99000000000001, 0.0)],
        &[lv(100.01, 4.0)],
        6,
        11,
    )
    .expect("apply");
    let sent = published(&mut core);
    let Some(feed_event::Event::OrderBookDelta(reset)) = &sent[0].2.event else {
        panic!("no delta");
    };
    assert!(reset.reset);
    let prices: Vec<f64> = reset.bids.iter().map(|l| l.price).collect();
    assert_eq!(
        prices,
        [99.99, 99.98],
        "best first, without the empty level"
    );

    let reply = ViewReply::decode(core.view(BOOK, &[]).unwrap()).unwrap();
    let Some(view_reply::Result::Book(book)) = reply.result else {
        panic!("no book");
    };
    assert_eq!(
        book.bids,
        [md::Level {
            price: 99.98,
            qty: 1.0
        }]
    );
    assert_eq!(book.asks.len(), 2);
    assert_eq!((book.conn_epoch, book.seq, book.md_ts_ns), (42, 2, 11));
}

#[test]
fn a_crossed_book_is_not_published() {
    let mut core = live(&[BOOK]);
    core.reset_book(42, BOOK, &[lv(1.0, 1.0)], &[lv(2.0, 1.0)], 0, 1)
        .expect("reset");
    published(&mut core);
    let crossed = core.apply_book(42, BOOK, &[lv(2.0, 1.0)], &[], 0, 2);
    assert_eq!(crossed, Err(BookError::Crossed));
    assert!(published(&mut core).is_empty());
    let reply = ViewReply::decode(core.view(BOOK, &[]).unwrap()).unwrap();
    assert_eq!(reply.error, "not_synced");
}

#[test]
fn view_answers_by_topic() {
    let quote = "bestquote.Mexc_Spot_BTCUSDT";
    let mut core = live(&[TRADE, BOOK, quote]);
    core.send(
        42,
        quote,
        feed_event::Event::BestQuote(BestQuote::default()),
        1,
    );
    let error = |core: &Core, key: &str, request: &[u8]| {
        ViewReply::decode(core.view(key, request).unwrap())
            .unwrap()
            .error
    };
    assert_eq!(error(&core, quote, &[]), "unsupported");
    assert_eq!(error(&core, BOOK, &[]), "not_synced");
    assert_eq!(error(&core, TRADE, &[0xff]), "invalid");
    assert_eq!(error(&core, TRADE, &[]), "");
    assert!(core.view("trade.Mexc_Spot_ETHUSDT", &[]).is_none());
}

#[test]
fn a_tape_records_the_time_without_a_subscription() {
    let mut core = live(&[TRADE]);
    core.send(42, TRADE, trade("a"), 10);
    core.down(42, 20);
    core.dial();
    core.up(43);
    core.subscribed(43, TRADE, 30);
    let reply = ViewReply::decode(core.view(TRADE, &[]).unwrap()).unwrap();
    let Some(view_reply::Result::Tape(page)) = reply.result else {
        panic!("no tape");
    };
    assert_eq!(page.continuous_since_ns, 30);
    let head = page.head.expect("head");
    assert_eq!(
        (head.conn_epoch, head.seq),
        (43, 0),
        "nothing on this one yet"
    );
}

#[test]
fn the_tape_budget_is_the_workers_and_the_oldest_event_goes_first() {
    let agg = "aggtrade.Mexc_Spot_BTCUSDT";
    let mut core = live(&[TRADE, agg]);
    core.send(42, TRADE, trade("a"), 1);
    let one = core.usage.bytes();
    core.limits.budget_bytes = 3 * one;
    for (at, key) in [(2, agg), (3, agg), (4, TRADE)] {
        core.send(42, key, trade("b"), at);
    }
    let times = |core: &Core, key: &str| -> Vec<i64> {
        let reply = ViewReply::decode(core.view(key, &[]).unwrap()).unwrap();
        let Some(view_reply::Result::Tape(page)) = reply.result else {
            panic!("no tape");
        };
        page.events.iter().map(|e| e.md_ts_ns).collect()
    };
    assert_eq!(times(&core, TRADE), [4], "the first trade was the oldest");
    assert_eq!(times(&core, agg), [3, 2]);
    core.want(desired(2, &[TRADE]));
    assert_eq!(
        core.usage.bytes(),
        one,
        "a feed that leaves gives its share back"
    );
}
