# mexc_md

MEXC spot market data as an MD worker of its own ([mftiko PROTOCOL §13](https://github.com/BullionBear/mftiko/blob/main/docs/PROTOCOL.md#13-md-worker-的實作契約e24)), written with [`mftik-md`](../../../crates/mftik-md). mftiko has no MEXC adapter; a session names this program under `sources`.

It serves `trade`, `bestquote`, and `orderbook_delta` of `Mexc_Spot_*`, at most 30 feeds in one worker, which is MEXC's limit for a connection.

`params` are all optional:

```json
{"speed": "10ms", "ws": "wss://wbs-api.mexc.com/ws", "rest": "https://api.mexc.com"}
```

`speed` is how often MEXC sends, `10ms` or `100ms`. No API key is needed. It connects to MEXC directly: it does not use an HTTP proxy.

## Check it

`mftiko-conformance` comes from the pinned mftiko commit (`scripts/install-mftiko-conformance`). It stands in for the shim, NATS, and SYM. The market data is MEXC's own, so this needs the network:

```bash
cargo build -p mftik-mexc-md
mftiko-conformance -plane md \
  -feeds trade.Mexc_Spot_BTCUSDT,orderbook_delta.Mexc_Spot_BTCUSDT,bestquote.Mexc_Spot_BTCUSDT \
  -disrupt 'kill -USR1 $WORKER_PID' \
  -- target/debug/mexc_md
```

`SIGUSR1` drops the connection. It is this program's own, for the `reconnect` check.

## Deploy it

```bash
cargo build --release -p mftik-mexc-md
mftiko-pack -kind md.conn -bin target/release/mexc_md -name mexc_md -repo registry.example/acme/mexc_md -tag v1
```

```yaml
sources:
  - name: mexc
    repository: registry.example/acme/mexc_md
    ref: v1
feeds:
  - {feed: orderbook_delta.Mexc_Spot_BTCUSDT, md_instance: md-1, source: mexc}
  - {feed: trade.Mexc_Spot_BTCUSDT, md_instance: md-1, source: mexc}
```

The MD instance has to allow declared sources, and **SYM has to list `Mexc_Spot` instruments**. It does not today, so on a real deployment every feed is `REJECTED` with `not listed`.

## What MEXC does

Checked against the live venue on 2027-01-01:

- Depth increments join up: each starts at the version after the last one's `toVersion`.
- `GET /api/v3/depth` can lag the stream, so the first snapshot is often too old and is asked for again. It has at most 2000 levels a side, whatever `limit` says.
- A refused subscription is answered with `code` 0. Only `msg` tells.
- `tradeType` is the taker's side, 1 buys and 2 sells. It agrees with `isBuyerMaker` of `GET /api/v3/trades`.
- A connection lasts at most 24 hours. This program reconnects after 23. The tape records the gap, and the book starts over.
