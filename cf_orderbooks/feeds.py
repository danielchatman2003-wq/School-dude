"""WebSocket order-book adapters, one per CF Benchmarks BTC constituent exchange.

Each adapter connects to the exchange's public market-data WebSocket (no API
key needed), subscribes to BTC order books, and keeps a local `Book` per pair
up to date. Every adapter reconnects with backoff and rebuilds from a fresh
snapshot on reconnect.
"""

import asyncio
import itertools
import json
import logging
import time

import websockets

from .book import Book

log = logging.getLogger("cf_orderbooks")


class Feed:
    name = "base"
    url = ""
    ping_interval: float | None = 20  # websocket-level pings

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
                    ka = asyncio.create_task(self.keepalive(ws))
                    try:
                        async for raw in ws:
                            await self.handle(ws, json.loads(raw))
                    finally:
                        ka.cancel()
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001 - keep every feed alive
                self.last_error = f"{type(e).__name__}: {e}"[:200]
                log.warning("%s: %s", self.name, self.last_error)
            self.connected = False
            self.reconnects += 1
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)


# --------------------------------------------------------------------------
class Kraken(Feed):
    """Kraken WebSocket v2, `book` channel (snapshot + incremental updates)."""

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
            if m["type"] == "snapshot":
                b.replace(((x["price"], x["qty"]) for x in d["bids"]),
                          ((x["price"], x["qty"]) for x in d["asks"]))
                continue
            for x in d["bids"]:
                b.set_level("bid", x["price"], x["qty"])
            for x in d["asks"]:
                b.set_level("ask", x["price"], x["qty"])
            b.touch()


# --------------------------------------------------------------------------
class Coinbase(Feed):
    """Coinbase Advanced Trade WebSocket, `level2` channel (full depth)."""

    name = "coinbase"
    url = "wss://advanced-trade-ws.coinbase.com"

    async def subscribe(self, ws):
        self.sym = {f"BTC-{q}": f"BTC/{q}" for q in self.quotes}
        for channel in ("level2", "heartbeats"):
            await ws.send(json.dumps({
                "type": "subscribe", "product_ids": list(self.sym), "channel": channel,
            }))

    async def handle(self, ws, m):
        if m.get("type") == "error":
            self.last_error = m.get("message", str(m))
            return
        if m.get("channel") != "l2_data":
            return
        for ev in m["events"]:
            b = self.book(self.sym[ev["product_id"]])
            if ev["type"] == "snapshot":
                b.clear()
            for u in ev["updates"]:
                b.set_level("bid" if u["side"] == "bid" else "ask",
                            u["price_level"], u["new_quantity"])
            b.touch()


# --------------------------------------------------------------------------
class Bitstamp(Feed):
    """Bitstamp WebSocket v2, `order_book_*` channel (top 100 per side, full
    snapshot on every change). The diff channel needs a REST snapshot to seed
    it, so the snapshot channel is used to stay WebSocket-only."""

    name = "bitstamp"
    url = "wss://ws.bitstamp.net"

    async def subscribe(self, ws):
        self.sym = {f"order_book_btc{q.lower()}": f"BTC/{q}" for q in self.quotes}
        for ch in self.sym:
            await ws.send(json.dumps({"event": "bts:subscribe", "data": {"channel": ch}}))

    async def handle(self, ws, m):
        ev = m.get("event")
        if ev == "bts:request_reconnect":
            raise ConnectionError("server requested reconnect")
        if ev != "data" or m.get("channel") not in self.sym:
            return
        d = m["data"]
        self.book(self.sym[m["channel"]]).replace(d["bids"], d["asks"])


# --------------------------------------------------------------------------
class Gemini(Feed):
    """Gemini market data v2, `l2` subscription (first message is the full book)."""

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
        b.touch()


# --------------------------------------------------------------------------
class CryptoCom(Feed):
    """Crypto.com Exchange v1 market WebSocket, `book.{instrument}.{depth}`
    with SNAPSHOT_AND_UPDATE (snapshot then deltas)."""

    name = "cryptocom"
    url = "wss://stream.crypto.com/exchange/v1/market"
    DEPTH = 50

    def max_depth(self):
        return self.DEPTH

    async def subscribe(self, ws):
        self.sym = {f"BTC_{q}": f"BTC/{q}" for q in self.quotes}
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
        b = self.book(self.sym[r["instrument_name"]])
        for d in r.get("data", []):
            if r.get("channel") == "book":
                b.replace(((p, q) for p, q, *_ in d["bids"]),
                          ((p, q) for p, q, *_ in d["asks"]))
            elif r.get("channel") == "book.update":
                u = d.get("update", {})
                for p, q, *_ in u.get("bids", []):
                    b.set_level("bid", p, q)
                for p, q, *_ in u.get("asks", []):
                    b.set_level("ask", p, q)
                b.touch()


# --------------------------------------------------------------------------
class LMAX(Feed):
    """LMAX Digital public market-data WebSocket, ORDER_BOOK channel
    (each message is a full snapshot of the book)."""

    name = "lmax"
    url = "wss://public-data-api.london-digital.lmax.com/v1/web-socket"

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
        pairs = lambda flat: zip(flat[0::2], flat[1::2])  # noqa: E731
        self.book(self.sym[d["symbol"]]).replace(pairs(d["bids"]), pairs(d["asks"]))


FEEDS = {f.name: f for f in (Bitstamp, Bullish, Coinbase, CryptoCom, Gemini, Kraken, LMAX)}
