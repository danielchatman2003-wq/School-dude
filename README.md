# CF Benchmarks BTC order books

Streams the live BTC order book from every exchange that currently feeds the
CME CF Bitcoin Reference Rate / Real Time Index (BRR, BRRNY, BRRAP, BRTI) over
each exchange's public WebSocket. No API keys are needed.

Constituents are taken from CF Benchmarks' Constituent Exchanges List v13.7
(24 Aug 2026):

Each venue uses the fastest **public** (no API key) order-book feed it offers.
Measured from a US cloud host, BTC/USD, Dec 2026:

| Exchange     | BTC/USD | BTC/EUR | Feed | Book updates/s | Depth |
|--------------|:-:|:-:|------|------:|------|
| Bitstamp     | ✓ | ✓ | `live_orders` (every order event), seeded from REST L3 snapshot | ~400 | full |
| Kraken       | ✓ | ✓ | v2 `book`, tick-by-tick | ~300 | 1000 |
| Gemini       | ✓ |   | v2 `l2`, tick-by-tick | ~115 | full |
| Crypto.com   | ✓ |   | `book.BTC_USD.50`, deltas every 10 ms (sequence-checked) | ~80 | 50 |
| Coinbase     | ✓ | ✓ | Advanced Trade `level2` (~50 ms batches, sequence-checked) | ~20 | full |
| Bullish      | ✓ |   | `l2Orderbook` | ~15 | ~200 |
| LMAX Digital | ✓ | ✓ | public `ORDER_BOOK` | 1 | ~45 |

Where the exchange is the limit:
- **Coinbase**: the unbatched Exchange `level2`/`full` feeds need a Coinbase Exchange API key.
- **LMAX**: the public feed publishes one snapshot per second; faster data needs an LMAX account (FIX/market-data API).
- **Bullish**: `l2Orderbook` is the fastest public feed.

itBit/Paxos was suspended as a constituent effective 27 Jul 2026, so it is not included.

## Run

```bash
pip install -r requirements.txt
```

```bash
python -m cf_orderbooks
```

Options:

- `--eur`: also stream BTC/EUR (the BTCEUR_RTI venues).
- `--exchanges kraken coinbase`: only some venues.
- `--jsonl books.jsonl --levels 25`: append a snapshot of every book (top N levels per side) each `--interval` seconds (default 0.1 s; also the screen refresh rate).
- `--ticks ticks.jsonl`: write **every** book update the moment it arrives (best bid/ask by default; `--tick-levels 10` for more depth). Each line has `recv_ts` (local) and `exch_ts` (exchange timestamp, when the feed sends one).
- `--duration 60`: stop after 60 s.
- `--quiet`: don't print the table.

The table shows best bid/ask, spread, depth held per side, updates/s, data age
and latency (local receive time minus exchange timestamp; needs an NTP-synced clock) per venue, plus the best bid and best ask across all BTC/USD venues.
Each feed reconnects automatically and rebuilds its book from a fresh snapshot.

For the lowest latency, run it on a machine close to the exchanges (most run in
AWS us-east-1 / London / Tokyo) with `orjson` and `uvloop` installed (in
`requirements.txt`; uvloop isn't available on Windows).
