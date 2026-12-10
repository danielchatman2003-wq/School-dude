# CF Benchmarks BTC order books

Streams the live BTC order book from every exchange that currently feeds the
CME CF Bitcoin Reference Rate / Real Time Index (BRR, BRRNY, BRRAP, BRTI) over
each exchange's public WebSocket. No API keys are needed.

Constituents are taken from CF Benchmarks' Constituent Exchanges List v13.7
(24 Aug 2026):

| Exchange     | BTC/USD | BTC/EUR | WebSocket feed used                                   |
|--------------|:-------:|:-------:|-------------------------------------------------------|
| Bitstamp     | ✓ | ✓ | `wss://ws.bitstamp.net` `order_book_*` (top 100, snapshots) |
| Bullish      | ✓ |   | `wss://api.exchange.bullish.com/.../orderbook` `l2Orderbook` |
| Coinbase     | ✓ | ✓ | `wss://advanced-trade-ws.coinbase.com` `level2` (full depth) |
| Crypto.com   | ✓ |   | `wss://stream.crypto.com/exchange/v1/market` `book.BTC_USD.50` |
| Gemini       | ✓ |   | `wss://api.gemini.com/v2/marketdata` `l2` (full depth)       |
| Kraken       | ✓ | ✓ | `wss://ws.kraken.com/v2` `book` depth 1000                   |
| LMAX Digital | ✓ | ✓ | `wss://public-data-api.london-digital.lmax.com/v1/web-socket` `ORDER_BOOK` |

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
- `--duration 60`: stop after 60 s.
- `--quiet`: don't print the table.

The table shows best bid/ask, spread, depth held per side, message count and
data age per venue, plus the best bid and best ask across all BTC/USD venues.
Each feed reconnects automatically and rebuilds its book from a fresh snapshot.
