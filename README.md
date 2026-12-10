# CF Benchmarks BTC order books (+ Binance, Bybit, Deribit)

Streams the live BTC order book from every exchange that currently feeds the
CME CF Bitcoin Reference Rate / Real Time Index (BRR, BRRNY, BRRAP, BRTI), plus
Binance, Bybit and Deribit, over each exchange's public WebSocket. No API keys
are needed.

Constituents are taken from CF Benchmarks' Constituent Exchanges List v13.7
(24 Aug 2026):

Each venue uses the fastest **public** (no API key) order-book feed it offers.
Measured from a US cloud host, BTC/USD, Dec 2026:

| Exchange     | BTC/USD | BTC/EUR | Feed | Book updates/s | Depth |
|--------------|:-:|:-:|------|------:|------|
| Bitstamp     | ✓ | ✓ | `live_orders` + `live_trades` (every order event), seeded from REST L3 snapshot | ~420 | full |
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

### Binance, Bybit, Deribit (not CF constituents)

| Venue | Book | Feed | Book updates/s | Depth |
|-------|------|------|------:|------|
| Binance | BTC/USDT spot | `depth@100ms` diffs + REST snapshot, real-time `bookTicker` laid over the top (by update id) | ~420 | 5000 |
| Binance | BTCUSDT perp | `depth@0ms` diffs + REST snapshot + `bookTicker` | ~600 | 1000 |
| Bybit | BTC/USDT spot | `orderbook.50` (20 ms) + `orderbook.1` (10 ms) laid over the top (by `seq`) | ~50 | 50 |
| Bybit | BTCUSDT perp | same, `linear` | ~80 | 50 |
| Deribit | BTC-PERPETUAL | `book.BTC-PERPETUAL.raw`, change_id gap-checked | ~5 | full |

Geo-blocking: Binance's main API and Bybit's REST API refuse US IP addresses.
From a blocked location, Binance spot switches to the market-data-only
`data-stream.binance.vision` / `data-api.binance.vision` hosts (same data), and the
Binance perp (whose REST snapshot is blocked) runs on `depth20@100ms` snapshots +
`depth@0ms` diffs + `bookTicker`: exact real-time top of book, 20 levels. Bybit
needs no REST call, so it works anywhere its WebSocket does.

itBit/Paxos was suspended as a constituent effective 27 Jul 2026, so it is not included.

## Trades

Every market above also streams its trades (same connection as the book where the
venue allows it), normalised to one format and written with `--trades FILE`:

```json
{"exchange": "coinbase", "pair": "BTC/USD", "price": 47375.68, "qty": 0.0053, "side": "sell",
 "trade_id": "1181221713", "exch_ts": 1796929547.013494, "recv_ts": 1796929547.099016}
```

- `side` is always the **taker** (aggressor) side. Coinbase publishes the maker side; it is flipped.
- `qty` is in the venue's book unit: BTC, except Deribit BTC-PERPETUAL (USD notional).
- Trades from before startup are dropped and trade ids are de-duplicated, so a
  reconnect fills gaps from the venue's replayed recent trades without duplicates.
- Extra flags: `block_trade` (Deribit, Bybit: off-book, can print away from the
  market, excluded from the on-screen stats), `liquidation` (Deribit, Binance
  futures), `side_inferred` (LMAX).

| Venue | Trade feed |
|-------|-----------|
| Bitstamp | `live_trades` |
| Kraken | v2 `trade` |
| Gemini | v2 `trade` (from the `l2` subscription) |
| Crypto.com | `trade.BTC_USD` |
| Coinbase | Advanced Trade `market_trades` |
| Bullish | `anonymousTrades` (separate trades endpoint) |
| LMAX | public `TICKER`, sent once per trade; no aggressor side, so it is inferred from bid/ask |
| Binance | `@trade` (spot and perp) |
| Bybit | `publicTrade` |
| Deribit | `trades.BTC-PERPETUAL.raw` |

## Volatility and $ per second

Recomputed every second from the live books (mid price sampled once a second),
annualized on a 24/7 calendar, in % (same convention as Deribit DVOL):

- **LIVE VOL**: exponentially weighted realized vol of 1-second returns, 30 s half-life, so it reacts within seconds.
- **rv 1m / 5m / 15m**: realized vol over fixed windows (computed over the time covered until a window fills).
- **σ $/s**: the 1-sigma expected price move per second in dollars, `mid × live vol / √(seconds per year)`.
- **CF composite**: the same measures on the median mid of the CF constituents' BTC/USD books.
- **Implied vol**: Deribit's DVOL (30-day BTC implied vol) from Deribit's public feed, with the implied − realized spread.
- **$/s traded**: notional traded per second (1-minute average) per venue and in total, with the taker-buy share.

`--vol vol.jsonl` writes, every second, one line per book (and the composite) with
`mid, live_vol, sigma_per_s, sigma_per_min, rv_1m, rv_5m, rv_15m`, plus a DVOL line.

1-second sampling picks up bid/ask bounce, so wide-spread or slow venues (Gemini,
LMAX) read higher than the rest; the composite is the steadier number.

## Run

```bash
pip install -r requirements.txt
```

```bash
python -m cf_orderbooks
```

Options:

- `--eur`: also stream BTC/EUR (the BTCEUR_RTI venues).
- `--exchanges kraken binance deribit`: only some venues.
- `--cf-only`: only the 7 CF constituents.
- `--jsonl books.jsonl --levels 25`: append a snapshot of every book (top N levels per side) each `--interval` seconds (default 0.1 s; also the screen refresh rate).
- `--vol vol.jsonl`: live vol, realized vol and $ move per second for every book, every second.
- `--trades trades.jsonl`: write every trade from every venue as it arrives.
- `--ticks ticks.jsonl`: write **every** book update the moment it arrives (best bid/ask by default; `--tick-levels 10` for more depth). Each line has `recv_ts` (local) and `exch_ts` (exchange timestamp, when the feed sends one).
- `--duration 60`: stop after 60 s.
- `--quiet`: don't print the table.

The table shows best bid/ask, spread, depth held per side, updates/s, data age
and latency (local receive time minus exchange timestamp; needs an NTP-synced clock), plus the
last trade, its taker side, trades in the last minute and taker buy/sell volume in the last minute, per venue, plus the best bid and best ask across the CF constituents' BTC/USD books.
Each feed reconnects automatically and rebuilds its book from a fresh snapshot.

For the lowest latency, run it on a machine close to the exchanges (most run in
AWS us-east-1 / London / Tokyo) with `orjson` and `uvloop` installed (in
`requirements.txt`; uvloop isn't available on Windows).

## Kalshi 15-minute BTC market vs BRTI (read-only)

`cf_orderbooks/brti.py` rebuilds the CME CF Bitcoin Real Time Index (BRTI) every
200 ms from the 7 constituent books, following the published methodology.
`cf_orderbooks/kalshi.py` streams Kalshi's authenticated WebSocket (order book,
ticker and trades) for the open `KXBTC15M` markets. It never places orders.

```bash
export KALSHI_API_KEY_ID=...                 # your key id
export KALSHI_PRIVATE_KEY_PATH=/path/to.key  # never commit this file
python -m cf_orderbooks.kalshi_test --duration 300 --log kalshi.jsonl
```

The test streams all 12 books (CF venues plus Binance, Bybit, Deribit), builds a
FAST BRTI from the lead venues (each corrected for its basis to BRTI), prices the
YES contract off both BRTI and FAST BRTI, and prints a speed report: Kalshi host
race and latency, how late Kalshi's own BRTI series arrives, replica accuracy,
and a lead table of how far each venue leads BRTI and Kalshi's YES price.
`--lead venue:pair ...` picks the books used for FAST BRTI.

## Faster feeds (Dec 2026)

Added venues, each on its fastest public feed:

| Venue | Book | Feed |
|---|---|---|
| Kalshi Perps | KXBTCPERP (0.0001 BTC contracts, shown in USD/BTC) | margin WebSocket `orderbook_delta` (every change, ~600/s) + trades; needs the Kalshi key env vars |
| OKX | BTC-USDT, BTC-USDT-SWAP | `books` + `bbo-tbt` (10 ms) + trades, on port 443 |
| Bitget | BTCUSDT spot / USDT-futures | `books` + `books1` + trades |
| Hyperliquid | BTC perp | `l2Book` + `bbo` + trades (Tokyo; ~300 ms from the US) |
| Coinbase Derivatives | BIP-20DEC30-CDE (US perp, 0.01 BTC contracts) | Advanced Trade `level2` + trades |
| Coinbase spot | BTC-USD | Exchange `ticker` (real time, every match) laid over the 50 ms batched level2 top of book |

Kalshi Perps starts automatically when `KALSHI_API_KEY_ID` and `KALSHI_PRIVATE_KEY_PATH` are set.
Binance's binary SBE feed and OKX's port 8443 are not reachable from US addresses / through
proxies that only allow port 443; run outside the US to use them.
