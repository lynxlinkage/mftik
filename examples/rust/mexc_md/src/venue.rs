//! MEXC spot's public websocket and REST, as far as this worker uses them.
//!
//! Requests are JSON, pushes are protobuf. The messages are the fields used
//! here of <https://github.com/mexcdevelop/websocket-proto> (Apache-2.0),
//! with its tags.

use mftik_md::event::{BestQuote, Meta, Trade, feed_event::Event};
use mftik_md::{Level, Side};
use prost::Message;
use serde::Deserialize;

use crate::depth::{Diff, Snapshot};

/// `PushDataV3ApiWrapper`. The bodies are a oneof there; on the wire that is
/// the same as at most one of them being set.
#[derive(Clone, PartialEq, Message)]
pub struct Push {
    #[prost(string, tag = "1")]
    pub channel: String,
    /// When MEXC sent it, in milliseconds.
    #[prost(int64, optional, tag = "6")]
    pub send_time: Option<i64>,
    #[prost(message, optional, tag = "313")]
    pub depth: Option<PushDepth>,
    #[prost(message, optional, tag = "314")]
    pub deals: Option<PushDeals>,
    #[prost(message, optional, tag = "315")]
    pub quote: Option<PushQuote>,
}

#[derive(Clone, PartialEq, Message)]
pub struct PushDepth {
    #[prost(message, repeated, tag = "1")]
    pub asks: Vec<PushLevel>,
    #[prost(message, repeated, tag = "2")]
    pub bids: Vec<PushLevel>,
    #[prost(string, tag = "4")]
    pub from_version: String,
    #[prost(string, tag = "5")]
    pub to_version: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct PushLevel {
    #[prost(string, tag = "1")]
    pub price: String,
    #[prost(string, tag = "2")]
    pub quantity: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct PushDeals {
    #[prost(message, repeated, tag = "1")]
    pub deals: Vec<PushDeal>,
}

#[derive(Clone, PartialEq, Message)]
pub struct PushDeal {
    #[prost(string, tag = "1")]
    pub price: String,
    #[prost(string, tag = "2")]
    pub quantity: String,
    /// The taker's side: 1 buys, 2 sells. It agrees with `isBuyerMaker` of
    /// `GET /api/v3/trades`.
    #[prost(int32, tag = "3")]
    pub trade_type: i32,
    #[prost(int64, tag = "4")]
    pub time: i64,
    #[prost(string, tag = "5")]
    pub trade_id: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct PushQuote {
    #[prost(string, tag = "1")]
    pub bid_price: String,
    #[prost(string, tag = "2")]
    pub bid_quantity: String,
    #[prost(string, tag = "3")]
    pub ask_price: String,
    #[prost(string, tag = "4")]
    pub ask_quantity: String,
}

/// The channel of a topic, `None` for one this worker does not serve.
pub fn channel(topic: &str, speed: &str, symbol: &str) -> Option<String> {
    let stream = match topic {
        "trade" => "deals",
        "bestquote" => "bookTicker",
        "orderbook_delta" => "depth",
        _ => return None,
    };
    Some(format!(
        "spot@public.aggre.{stream}.v3.api.pb@{speed}@{symbol}"
    ))
}

/// The venue's answer to one request.
#[derive(Debug, PartialEq, Deserialize)]
pub struct Ack {
    #[serde(default)]
    pub id: u64,
    #[serde(default)]
    pub msg: String,
}

impl Ack {
    /// `code` is 0 for a refused subscription too. Only the text tells: it is
    /// the channel when it worked, and `Not Subscribed successfully! …` when
    /// it did not.
    pub fn accepted(&self, channel: &str) -> bool {
        self.msg == channel
    }
}

const MS: i64 = 1_000_000;

fn number(text: &str) -> Result<f64, String> {
    match text.parse::<f64>() {
        Ok(n) if n.is_finite() && n >= 0.0 => Ok(n),
        _ => Err(format!("not a quantity or price: {text:?}")),
    }
}

fn version(text: &str) -> Result<u64, String> {
    text.parse().map_err(|_| format!("not a version: {text:?}"))
}

pub fn diff(push: &PushDepth, send_time: Option<i64>) -> Result<Diff, String> {
    let side = |levels: &[PushLevel]| -> Result<Vec<Level>, String> {
        let level = |l: &PushLevel| {
            Ok(Level {
                price: number(&l.price)?,
                size: number(&l.quantity)?,
            })
        };
        levels.iter().map(level).collect()
    };
    Ok(Diff {
        from: version(&push.from_version)?,
        to: version(&push.to_version)?,
        bids: side(&push.bids)?,
        asks: side(&push.asks)?,
        exch_ts_ns: send_time.unwrap_or(0) * MS,
    })
}

pub fn trade(deal: &PushDeal) -> Result<Event, String> {
    let side = match deal.trade_type {
        1 => Side::Buy,
        2 => Side::Sell,
        other => return Err(format!("tradeType {other}")),
    };
    Ok(Event::Trade(Trade {
        meta: Some(Meta {
            exch_ts_ns: deal.time * MS,
        }),
        trade_id: deal.trade_id.clone(),
        price: number(&deal.price)?,
        qty: number(&deal.quantity)?,
        side: side.into(),
    }))
}

pub fn quote(push: &PushQuote, send_time: Option<i64>) -> Result<Event, String> {
    Ok(Event::BestQuote(BestQuote {
        meta: Some(Meta {
            exch_ts_ns: send_time.unwrap_or(0) * MS,
        }),
        bid: number(&push.bid_price)?,
        bid_qty: number(&push.bid_quantity)?,
        ask: number(&push.ask_price)?,
        ask_qty: number(&push.ask_quantity)?,
    }))
}

/// The body of `GET /api/v3/depth`.
pub fn snapshot(body: &[u8]) -> Result<Snapshot, String> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Body {
        last_update_id: u64,
        bids: Vec<(String, String)>,
        asks: Vec<(String, String)>,
        #[serde(default)]
        timestamp: i64,
    }
    let body: Body = serde_json::from_slice(body).map_err(|err| format!("depth: {err}"))?;
    let side = |levels: Vec<(String, String)>| -> Result<Vec<Level>, String> {
        let level = |(price, size): (String, String)| {
            Ok(Level {
                price: number(&price)?,
                size: number(&size)?,
            })
        };
        levels.into_iter().map(level).collect()
    };
    Ok(Snapshot {
        id: body.last_update_id,
        bids: side(body.bids)?,
        asks: side(body.asks)?,
        exch_ts_ns: body.timestamp * MS,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const DEALS: &str = "spot@public.aggre.deals.v3.api.pb@10ms@BTCUSDT";

    /// The venue's own texts, recorded on 2027-01-01. Every one has code 0.
    #[test]
    fn only_the_text_of_an_answer_tells_a_refusal() {
        let ack = |text: &str| serde_json::from_str::<Ack>(text).expect("ack");
        let yes = ack(&format!(r#"{{"id":2,"code":0,"msg":"{DEALS}"}}"#));
        assert_eq!((yes.id, yes.accepted(DEALS)), (2, true));
        let no = ack(&format!(
            r#"{{"id":4,"code":0,"msg":"Not Subscribed successfully! [{DEALS}].  Reason： Blocked! "}}"#
        ));
        assert!(!no.accepted(DEALS));
        assert!(!ack(r#"{"id":0,"code":0,"msg":"PONG"}"#).accepted(DEALS));
    }

    #[test]
    fn topics_map_to_channels() {
        assert_eq!(channel("trade", "10ms", "BTCUSDT").as_deref(), Some(DEALS));
        assert_eq!(channel("kline_1m", "10ms", "BTCUSDT"), None);
    }

    /// The first deal and quote the probe printed, encoded with the venue's
    /// tags by hand, so a wrong tag here does not go unnoticed.
    #[test]
    fn a_push_decodes_by_the_venues_tags() {
        let mut deal = vec![0x0a, 8];
        deal.extend(b"49292.02");
        deal.extend([0x12, 10]);
        deal.extend(b"0.00508263");
        deal.extend([0x18, 1]);
        deal.extend([0x2a, 3]);
        deal.extend(b"a_b");
        let mut deals = vec![0x0a, deal.len() as u8];
        deals.extend(deal);
        // Field 314, length-delimited: 314 << 3 | 2 = 2514.
        let mut push = vec![0x0a, DEALS.len() as u8];
        push.extend(DEALS.as_bytes());
        push.extend([0x30, 5, 0xd2, 0x13, deals.len() as u8]);
        push.extend(deals);
        let push = Push::decode(push.as_slice()).expect("push");
        assert_eq!((push.channel.as_str(), push.send_time), (DEALS, Some(5)));
        let Ok(Event::Trade(trade)) = trade(&push.deals.expect("deals").deals[0]) else {
            panic!("no trade");
        };
        assert_eq!((trade.price, trade.qty), (49292.02, 0.00508263));
        assert_eq!((trade.side(), trade.trade_id.as_str()), (Side::Buy, "a_b"));
    }

    #[test]
    fn a_number_that_is_not_one_is_an_error() {
        for bad in ["", "abc", "NaN", "inf", "-1"] {
            assert!(number(bad).is_err(), "{bad}");
        }
        let bad = PushDeal {
            trade_type: 3,
            ..PushDeal::default()
        };
        assert!(trade(&bad).is_err());
    }

    #[test]
    fn a_snapshot_reads_the_rest_body() {
        let body = br#"{"lastUpdateId":90753619407,"bids":[["49285.84","15.32582200"]],"asks":[],"timestamp":1798775770792}"#;
        let got = snapshot(body).expect("snapshot");
        assert_eq!((got.id, got.exch_ts_ns), (90753619407, 1798775770792000000));
        assert_eq!((got.bids[0].price, got.bids[0].size), (49285.84, 15.325822));
    }
}
