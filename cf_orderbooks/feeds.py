"""WebSocket order-book adapters, one per CF Benchmarks BTC constituent exchange.

Each adapter uses the fastest *public* (no API key) order-book feed the exchange
offers, measured against the alternatives (BTC/USD, Dec 2026):

  exchange    feed                                      ~msgs/s  notes
  kraken      v2 `book` depth 1000                         ~300  tick-by-tick deltas
  bitstamp    `live_orders` (order-by-order, L3)           ~390  + REST L3 snapshot seed;
                                                                 `order_book` is capped at 10/s
  cryptocom   `book.BTC_USD.50`, SNAPSHOT_AND_UPDATE 10ms   ~75  deltas, sequence-checked
  gemini      v2 `l2`                                       ~75  tick-by-tick deltas
  coinbase    Advanced Trade `level2`                       ~20  ~50 ms batches; the unbatched
                                                                 Exchange level2/full channels
                                                                 require an API key
  bullish     `l2Orderbook`                                 ~15  fastest public Bullish feed
  lmax        public `ORDER_BOOK`                            ~1  LMAX publishes 1 snapshot/s
                                                                 publicly; faster needs FIX

Every adapter reconnects with backoff and rebuilds from a fresh snapshot.
"""

import asyncio
import itertools
import json
import logging
import time
import urllib.request
from datetime import datetime

import websockets

from .book import Book

try:
    import orjson
    loads = orjson.loads
except ImportError:  # pragma: no cover
    loads = json.loads

log = logging.getLogger("cf_orderbooks")


def iso_ts(s: str) -> float:
    """ISO-8601 'YYYY-MM-DDTHH:MM:SS.fffffffffZ' -> epoch seconds (any fraction length)."""
    s = s.rstrip("Z")
    frac = 0.0
    if "." in s:
        s, f = s.split(".", 1)
        frac = float("0." + f)
    return datetime.fromisoformat(s + "+00:00").timestamp() + frac


class Resync(Exception):
    """Raised by a feed to force a reconnect and fresh snapshot."""


class Feed:
    name = "base"
    url = ""
    ping_interval: float | None = 20  # websocket-level pings
    stall_timeout: float = 15         # reconnect if no message arrives for this long

    def __init__(self, quotes: list[str], books: dict):
        self.quotes = quotes
        self.books = books  # shared dict (exchange, pair) -> Book
        self.connected = False
        self.reconnects = 0
        self.last_error = ""
        self.pairs = {q: f"BTC/{q}" for q in quotes}
        for pair in self.pairs.values():
            books[(self.name, pair)] = Book(self.name, pair, self.max_depth())

    def max_depth(self):
        return None

    def book(self, pair) -> Book:
        return self.books[(self.name, pair)]

    # subclasses implement these
    async def subscribe(self, ws):
        raise NotImplementedError

    async def handle(self, ws, msg):
        raise NotImplementedError

    async def keepalive(self, ws):
        """Application-level keepalive, for feeds that need one."""

    async def _watchdog(self, ws):
        while True:
            await asyncio.sleep(1)
            if time.monotonic() - self.last_msg > self.stall_timeout:
                self.last_error = f"no data for {self.stall_timeout:.0f}s, reconnecting"
                log.warning("%s: %s", self.name, self.last_error)
                await ws.close()
                return

    async def run(self):
        backoff = 1
        while True:
            try:
                async with websockets.connect(
                    self.url,
                    ping_interval=self.ping_interval,
                    max_size=None,
                    open_timeout=20,
                ) as ws:
                    for pair in self.pairs.values():
                        self.book(pair).clear()
                    await self.subscribe(ws)
                    self.connected = True
                    backoff = 1
                    self.last_msg = time.monotonic()
                    ka = asyncio.create_task(self.keepalive(ws))
                    wd = asyncio.create_task(self._watchdog(ws))
                    try:
                        async for raw in ws:
                            self.last_msg = time.monotonic()
                            await self.handle(ws, loads(raw))
                    finally:
                        ka.cancel()
                        wd.cancel()
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001 - keep every feed alive
                self.last_error = f"{type(e).__name__}: {e}"[:200]
                log.warning("%s: %s", self.name, self.last_error)
                if isinstance(e, Resync):
                    backoff = 0
            self.connected = False
            self.reconnects += 1
            await asyncio.sleep(backoff)
            backoff = min(max(backoff, 0.5) * 2, 60)


# --------------------------------------------------------------------------
class Kraken(Feed):
    """Kraken WebSocket v2, `book` channel (snapshot + tick-by-tick updates)."""

    name = "kraken"
    url = "wss://ws.kraken.com/v2"
    DEPTH = 1000  # max Kraken allows; the client must trim to this depth

    def max_depth(self):
        return self.DEPTH

    async def subscribe(self, ws):
        self.sym = {f"BTC/{q}": f"BTC/{q}" for q in self.quotes}
        await ws.send(json.dumps({
            "method": "subscribe",
            "params": {"channel": "book", "symbol": list(self.sym), "depth": self.DEPTH},
        }))

    async def handle(self, ws, m):
        if m.get("channel") != "book":
            if m.get("success") is False:
                self.last_error = str(m.get("error"))
            return
        for d in m["data"]:
            b = self.book(self.sym[d["symbol"]])
            ts = iso_ts(d["timestamp"]) if d.get("timestamp") else None
            if m["type"] == "snapshot":
                b.replace(((x["price"], x["qty"]) for x in d["bids"]),
                          ((x["price"], x["qty"]) for x in d["asks"]), ts)
                continue
            for x in d["bids"]:
                b.set_level("bid", x["price"], x["qty"])
            for x in d["asks"]:
                b.set_level("ask", x["price"], x["qty"])
            b.touch(ts)


# --------------------------------------------------------------------------
class Coinbase(Feed):
    """Coinbase Advanced Trade WebSocket, `level2` channel (full depth, ~50 ms batches).

    Coinbase's unbatched feeds (Exchange `level2` / `full`) need an API key;
    this is the fastest public one."""

    name = "coinbase"
    url = "wss://advanced-trade-ws.coinbase.com"

    async def subscribe(self, ws):
        self.sym = {f"BTC-{q}": f"BTC/{q}" for q in self.quotes}
        self.seq = None
        for channel in ("level2", "heartbeats"):
            await ws.send(json.dumps({
                "type": "subscribe", "product_ids": list(self.sym), "channel": channel,
            }))

    async def handle(self, ws, m):
        if m.get("type") == "error":
            self.last_error = m.get("message", str(m))
            return
        # sequence_num is per connection, across all channels
        seq = m.get("sequence_num")
        if seq is not None:
            if self.seq is not None and seq != self.seq + 1:
                raise Resync(f"sequence gap {self.seq} -> {seq}")
            self.seq = seq
        if m.get("channel") != "l2_data":
            return
        ts = iso_ts(m["timestamp"]) if m.get("timestamp") else None
        for ev in m["events"]:
            b = self.book(self.sym[ev["product_id"]])
            if ev["type"] == "snapshot":
                b.clear()
            for u in ev["updates"]:
                b.set_level("bid" if u["side"] == "bid" else "ask",
                            u["price_level"], u["new_quantity"])
            b.touch(ts)


# --------------------------------------------------------------------------
class Bitstamp(Feed):
    """Bitstamp order-by-order (`live_orders`) feed, aggregated into a full-depth L2 book.

    The `order_book` channel is throttled to ~10 msgs/s; `live_orders` streams
    every order create/change/delete as it happens (~400 msgs/s on BTC/USD). The
    book is seeded from the REST L3 snapshot (`order_book?group=2`) and events are
    replayed on top of it by microtimestamp. The 10/s `order_book` channel is also
    subscribed as a drift check: if the top of book disagrees for ~3 s, it resyncs.
    """

    name = "bitstamp"
    url = "wss://ws.bitstamp.net"
    REST = "https://www.bitstamp.net/api/v2/order_book/{}/?group=2"
    MISMATCH_LIMIT = 30  # consecutive top-of-book disagreements (~3 s) before resync

    async def subscribe(self, ws):
        self.state = {}
        for q in self.quotes:
            mkt = f"btc{q.lower()}"
            self.state[mkt] = {
                "pair": f"BTC/{q}", "orders": {}, "buffer": [], "seeded": False,
                "mismatch": 0, "seed_task": None,
            }
            for ch in (f"live_orders_{mkt}", f"order_book_{mkt}"):
                await ws.send(json.dumps({"event": "bts:subscribe", "data": {"channel": ch}}))

    async def _seed(self, mkt):
        st = self.state[mkt]
        snap = await asyncio.to_thread(self._fetch, mkt)
        snap_ts = int(snap["microtimestamp"])
        b = self.book(st["pair"])
        b.clear()
        orders = st["orders"]
        orders.clear()
        for side, rows in (("bid", snap["bids"]), ("ask", snap["asks"])):
            for price, amount, oid in rows:
                p, a = float(price), float(amount)
                orders[int(oid)] = (side, p, a)
                b.add_qty(side, p, a)
        for ev, d in st["buffer"]:
            if int(d["microtimestamp"]) > snap_ts:
                self._apply(st, ev, d)
        st["buffer"].clear()
        st["seeded"] = True
        bb, ba = b.best_bid(), b.best_ask()
        if bb is None or ba is None or bb < ba:
            b.touch(snap_ts / 1e6)

    def _fetch(self, mkt):
        req = urllib.request.Request(self.REST.format(mkt), headers={"User-Agent": "cf-orderbooks"})
        with urllib.request.urlopen(req, timeout=15) as r:
            return json.loads(r.read())

    def _apply(self, st, ev, d):
        b = self.book(st["pair"])
        orders = st["orders"]
        oid = d["id"]
        old = orders.pop(oid, None)
        if old:
            b.add_qty(old[0], old[1], -old[2])
        if ev != "order_deleted":
            amount = float(d["amount_str"])
            if amount > 0:
                side = "bid" if d["order_type"] == 0 else "ask"
                price = float(d["price_str"])
                orders[oid] = (side, price, amount)
                b.add_qty(side, price, amount)

    async def handle(self, ws, m):
        ev = m.get("event")
        ch = m.get("channel", "")
        if ev == "bts:request_reconnect":
            raise Resync("server requested reconnect")
        mkt = ch.rsplit("_", 1)[-1]
        st = self.state.get(mkt)
        if st is None:
            return
        if ev == "bts:subscription_succeeded" and ch.startswith("live_orders_"):
            st["seed_task"] = asyncio.create_task(self._seed(mkt))
            return
        if ev in ("order_created", "order_changed", "order_deleted"):
            d = m["data"]
            if not st["seeded"]:
                st["buffer"].append((ev, d))
                return
            self._apply(st, ev, d)
            b = self.book(st["pair"])
            # An aggressive order is created before the resting orders it fills are
            # removed (same microtimestamp), so the book is briefly crossed mid-match.
            # Only publish once the match has finished and the book is consistent.
            bb, ba = b.best_bid(), b.best_ask()
            if bb is None or ba is None or bb < ba:
                b.touch(int(d["microtimestamp"]) / 1e6)
            return
        if ev == "data" and ch.startswith("order_book_") and st["seeded"]:
            self._check_drift(st, m["data"])
        t = st["seed_task"]
        if t is not None and t.done() and t.exception():
            raise Resync(f"snapshot failed: {t.exception()!r}")

    def _check_drift(self, st, d):
        b = self.book(st["pair"])
        ok = (d["bids"] and d["asks"]
              and b.best_bid() == float(d["bids"][0][0])
              and b.best_ask() == float(d["asks"][0][0]))
        st["mismatch"] = 0 if ok else st["mismatch"] + 1
        if st["mismatch"] >= self.MISMATCH_LIMIT:
            raise Resync("L3 book drifted from exchange top of book")


# --------------------------------------------------------------------------
class Gemini(Feed):
    """Gemini market data v2, `l2` (tick-by-tick; first message is the full book)."""

    name = "gemini"
    url = "wss://api.gemini.com/v2/marketdata"

    async def subscribe(self, ws):
        self.sym = {f"BTC{q}": f"BTC/{q}" for q in self.quotes}
        await ws.send(json.dumps({
            "type": "subscribe",
            "subscriptions": [{"name": "l2", "symbols": list(self.sym)}],
        }))

    async def handle(self, ws, m):
        if m.get("type") != "l2_updates":
            if m.get("result") == "error":
                self.last_error = m.get("message", str(m))
            return
        b = self.book(self.sym[m["symbol"]])
        for side, price, qty in m["changes"]:
            b.set_level("bid" if side == "buy" else "ask", price, qty)
        b.touch()  # Gemini's l2 updates carry no timestamp


# --------------------------------------------------------------------------
class CryptoCom(Feed):
    """Crypto.com Exchange v1, `book.{instrument}.50` with SNAPSHOT_AND_UPDATE at
    the fastest 10 ms cadence; update sequence (`u`/`pu`) is checked for gaps."""

    name = "cryptocom"
    url = "wss://stream.crypto.com/exchange/v1/market"
    DEPTH = 50  # max depth Crypto.com offers on this channel

    def max_depth(self):
        return self.DEPTH

    async def subscribe(self, ws):
        self.sym = {f"BTC_{q}": f"BTC/{q}" for q in self.quotes}
        self.last_u = {}
        await asyncio.sleep(1)  # exchange asks clients to wait 1s before sending
        await ws.send(json.dumps({
            "id": 1,
            "method": "subscribe",
            "params": {
                "channels": [f"book.{s}.{self.DEPTH}" for s in self.sym],
                "book_subscription_type": "SNAPSHOT_AND_UPDATE",
                "book_update_frequency": 10,
            },
            "nonce": int(time.time() * 1000),
        }))

    async def handle(self, ws, m):
        if m.get("method") == "public/heartbeat":
            await ws.send(json.dumps({"id": m["id"], "method": "public/respond-heartbeat"}))
            return
        if m.get("code", 0) != 0:
            self.last_error = f"{m.get('code')} {m.get('message', '')}"
            return
        r = m.get("result")
        if not r or r.get("instrument_name") not in self.sym:
            return
        inst = r["instrument_name"]
        b = self.book(self.sym[inst])
        for d in r.get("data", []):
            ts = d["t"] / 1000 if "t" in d else None
            if r.get("channel") == "book":
                b.replace(((p, q) for p, q, *_ in d["bids"]),
                          ((p, q) for p, q, *_ in d["asks"]), ts)
            elif r.get("channel") == "book.update":
                if self.last_u.get(inst) is not None and d.get("pu") != self.last_u[inst]:
                    raise Resync(f"{inst} sequence gap")
                u = d.get("update", {})
                for p, q, *_ in u.get("bids", []):
                    b.set_level("bid", p, q)
                for p, q, *_ in u.get("asks", []):
                    b.set_level("ask", p, q)
                b.touch(ts)
            self.last_u[inst] = d.get("u")


# --------------------------------------------------------------------------
class LMAX(Feed):
    """LMAX Digital public market-data WebSocket, ORDER_BOOK channel.

    LMAX publishes one full snapshot per second on its public feed (timestamps
    are whole seconds, so no latency is computed). Faster LMAX data requires an
    LMAX account (FIX / their market-data API)."""

    name = "lmax"
    url = "wss://public-data-api.london-digital.lmax.com/v1/web-socket"
    ping_interval = None  # LMAX closes the socket with 1008 "Excessive pings received"

    async def subscribe(self, ws):
        self.sym = {f"btc-{q.lower()}": f"BTC/{q}" for q in self.quotes}
        await ws.send(json.dumps({
            "type": "SUBSCRIBE",
            "channels": [{"name": "ORDER_BOOK", "instruments": list(self.sym)}],
        }))

    async def handle(self, ws, m):
        if m.get("type") == "ERROR" or "error_code" in m:
            self.last_error = str(m)[:200]
            return
        if m.get("type") != "ORDER_BOOK" or m.get("instrument_id") not in self.sym:
            return
        self.book(self.sym[m["instrument_id"]]).replace(
            ((x["price"], x["quantity"]) for x in m.get("bids", [])),
            ((x["price"], x["quantity"]) for x in m.get("asks", [])),
        )


# --------------------------------------------------------------------------
class Bullish(Feed):
    """Bullish Exchange public `l2Orderbook` WebSocket (JSON-RPC). Each update
    is a full snapshot; price/qty arrive as a flat [p, q, p, q, ...] list."""

    name = "bullish"
    url = "wss://api.exchange.bullish.com/trading-api/v1/market-data/orderbook"
    _ids = itertools.count(1)

    async def subscribe(self, ws):
        self.sym = {f"BTC{q}": f"BTC/{q}" for q in self.quotes}
        for s in self.sym:
            await ws.send(json.dumps({
                "jsonrpc": "2.0", "type": "command", "method": "subscribe",
                "params": {"topic": "l2Orderbook", "symbol": s},
                "id": str(next(self._ids)),
            }))

    async def keepalive(self, ws):
        while True:
            await asyncio.sleep(60)
            await ws.send(json.dumps({
                "jsonrpc": "2.0", "type": "command", "method": "keepalivePing",
                "params": {}, "id": str(next(self._ids)),
            }))

    async def handle(self, ws, m):
        if "error" in m:
            self.last_error = str(m["error"])[:200]
            return
        d = m.get("data")
        if m.get("dataType") != "V1TALevel2" or not d or d.get("symbol") not in self.sym:
            return
        ts = int(d["timestamp"]) / 1000 if d.get("timestamp") else None
        pairs = lambda flat: zip(flat[0::2], flat[1::2])  # noqa: E731
        self.book(self.sym[d["symbol"]]).replace(pairs(d["bids"]), pairs(d["asks"]), ts)


FEEDS = {f.name: f for f in (Bitstamp, Bullish, Coinbase, CryptoCom, Gemini, Kraken, LMAX)}
