# md_conform

The Python standard conformance source: a made-up market as an MD worker ([mftiko PROTOCOL §13](https://github.com/BullionBear/mftiko/blob/main/docs/PROTOCOL.md#13-md-worker-的實作契約e24)), written with `mftik.md`. It is the Python form of [`examples/rust/md_conform`](../../rust/md_conform) and takes the same `params`. It needs no venue and no network.

`MdConform` is the source, `Connection` is one connection's subscriptions and books, and `Market` is the venue.

## Check it

`mftiko-conformance` comes from the pinned mftiko commit (`scripts/install-mftiko-conformance`).

```bash
mftiko-conformance -plane md \
  -feeds trade.BinanceUM_Perp_BTCUSDT,orderbook_delta.BinanceUM_Perp_BTCUSDT,bestquote.BinanceUM_Perp_BTCUSDT \
  -disrupt 'kill -USR1 $WORKER_PID' \
  -env PYTHONPATH=examples/python/md_conform \
  -- python -m mftik.md.run md_conform:MdConform
```

All 19 checks pass, and none is skipped. CI runs this on 3.11, 3.12, and 3.13, and again in the rootfs that `mftik.pack` makes:

```bash
python -m mftik.pack -kind md.conn -dir examples/python/md_conform -target md_conform:MdConform \
  -name md_conform -repo registry.example/acme/md_conform
```
