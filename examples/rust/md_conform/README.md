# md_conform

The Rust standard conformance source: a made-up market as an MD worker ([mftiko PROTOCOL §13](https://github.com/BullionBear/mftiko/blob/main/docs/PROTOCOL.md#13-md-worker-的實作契約e24)), written with [`mftik-md`](../../../crates/mftik-md). It needs no venue and no network, so CI runs it on every pull request. For a real venue, see [`mexc_md`](../mexc_md).

It serves `trade`, `bestquote`, and `orderbook_delta` of any instrument that has a `price_tick`. The price is a random walk, and the book has ten levels a side. `src/market.rs` is the venue; `src/main.rs` is the source.

`params` are all optional:

```json
{"every_ms": 20, "lose_every": 50}
```

`every_ms` is the time between two steps of the market. Every `lose_every` updates the venue leaves one out, so the source goes through what a real one has to: it sees the hole in the ids, calls `lose_book`, and starts over with `reset_book`. 0 leaves none out.

## Check it

`mftiko-conformance` comes from the pinned mftiko commit (`scripts/install-mftiko-conformance`).

```bash
cargo build -p mftik-md-conform
mftiko-conformance -plane md \
  -feeds trade.BinanceUM_Perp_BTCUSDT,orderbook_delta.BinanceUM_Perp_BTCUSDT,bestquote.BinanceUM_Perp_BTCUSDT \
  -disrupt 'kill -USR1 $WORKER_PID' \
  -- target/debug/md_conform
```

All 19 checks pass, and none is skipped. `SIGUSR1` drops the connection. It is this program's own, for the `reconnect` check.
