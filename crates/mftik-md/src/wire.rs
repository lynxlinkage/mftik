//! What goes on C6: the 40-byte envelope, and `md.view` replies that carry an
//! event's bytes as they were published (PROTOCOL §7.1).

use bytes::{BufMut, Bytes, BytesMut};
use mftik_proto::wire::mftiko::md::v1::{BookSnapshot, Cursor, Gap};
use prost::Message;
use xxhash_rust::xxh64::xxh64;

/// Envelope version 1, 40 bytes: version, 7 reserved zero bytes, then
/// `md_ts_ns`, `conn_epoch`, `seq`, and the payload's xxHash64 with seed 0,
/// each little-endian.
pub(crate) const ENVELOPE: usize = 40;

pub(crate) fn envelope(md_ts_ns: i64, conn_epoch: u64, seq: u64, payload: &[u8]) -> Bytes {
    let mut out = BytesMut::with_capacity(ENVELOPE + payload.len());
    out.put_u64_le(1);
    out.put_i64_le(md_ts_ns);
    out.put_u64_le(conn_epoch);
    out.put_u64_le(seq);
    out.put_u64_le(xxh64(payload, 0));
    out.put_slice(payload);
    out.freeze()
}

/// `md.v1.TapeEvent` with `event` left encoded. An embedded message and a
/// `bytes` field have the same wire form, so the page is not re-encoded.
#[derive(Clone, PartialEq, Message)]
pub(crate) struct RawTapeEvent {
    #[prost(uint64, tag = "1")]
    pub conn_epoch: u64,
    #[prost(uint64, tag = "2")]
    pub seq: u64,
    #[prost(int64, tag = "3")]
    pub md_ts_ns: i64,
    #[prost(bytes = "bytes", tag = "4")]
    pub event: Bytes,
}

/// `md.v1.TapePage` over [`RawTapeEvent`].
#[derive(Clone, PartialEq, Message)]
pub(crate) struct RawTapePage {
    #[prost(message, repeated, tag = "1")]
    pub events: Vec<RawTapeEvent>,
    #[prost(bool, tag = "2")]
    pub more: bool,
    #[prost(message, optional, tag = "3")]
    pub next: Option<Cursor>,
    #[prost(int64, tag = "4")]
    pub continuous_since_ns: i64,
    #[prost(message, repeated, tag = "5")]
    pub gaps: Vec<Gap>,
    #[prost(message, optional, tag = "6")]
    pub head: Option<Cursor>,
}

/// `md.v1.ViewReply` over [`RawTapePage`]. At most one of the two is set.
#[derive(Clone, PartialEq, Message)]
pub(crate) struct RawViewReply {
    #[prost(string, tag = "1")]
    pub error: String,
    #[prost(message, optional, tag = "10")]
    pub tape: Option<RawTapePage>,
    #[prost(message, optional, tag = "11")]
    pub book: Option<BookSnapshot>,
}

pub(crate) fn view_error(code: &str) -> Bytes {
    RawViewReply {
        error: code.to_owned(),
        ..RawViewReply::default()
    }
    .encode_to_vec()
    .into()
}

#[cfg(test)]
mod tests {
    use mftik_proto::wire::mftiko::md::v1::{FeedEvent, Trade, ViewReply, feed_event, view_reply};

    use super::*;

    #[test]
    fn the_envelope_is_forty_bytes_little_endian() {
        let msg = envelope(7, 42, 3, b"abc");
        assert_eq!(msg.len(), ENVELOPE + 3);
        assert_eq!(&msg[..8], &[1, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(&msg[8..16], &7i64.to_le_bytes());
        assert_eq!(&msg[16..24], &42u64.to_le_bytes());
        assert_eq!(&msg[24..32], &3u64.to_le_bytes());
        // xxHash64 of "abc" with seed 0, from the reference implementation.
        assert_eq!(&msg[32..40], &0x44bc2cf5ad770999u64.to_le_bytes());
        assert_eq!(&msg[40..], b"abc");
    }

    #[test]
    fn a_raw_page_decodes_as_the_contract() {
        let event = FeedEvent {
            uid: 9,
            event: Some(feed_event::Event::Trade(Trade {
                trade_id: "t".into(),
                price: 1.5,
                ..Trade::default()
            })),
        };
        let raw = RawViewReply {
            tape: Some(RawTapePage {
                events: vec![RawTapeEvent {
                    conn_epoch: 1,
                    seq: 2,
                    md_ts_ns: 3,
                    event: event.encode_to_vec().into(),
                }],
                more: true,
                next: Some(Cursor {
                    conn_epoch: 1,
                    seq: 2,
                }),
                ..RawTapePage::default()
            }),
            ..RawViewReply::default()
        };
        let reply = ViewReply::decode(raw.encode_to_vec().as_slice()).expect("ViewReply");
        let Some(view_reply::Result::Tape(page)) = reply.result else {
            panic!("not a tape: {reply:?}");
        };
        assert_eq!(page.events[0].event.as_ref(), Some(&event));
        assert_eq!((page.events[0].seq, page.more), (2, true));
    }
}
