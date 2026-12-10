"""Binance, Bybit and Deribit BTC order books (not CF Benchmarks constituents).

Fastest public feeds, measured Dec 2026 (BTCUSDT / BTC-PERPETUAL):

  binance spot   diff `depth@100ms` + REST snapshot, with the real-time
                 `bookTicker` laid over the top of book (matched by update id)
  binance perp   diff `depth@0ms` (~40 msgs/s) + REST snapshot, plus `bookTicker`
                 (~600 msgs/s). If the REST API is geo-blocked (HTTP 451, e.g. from
                 the US), falls back to `depth20@100ms` snapshots + `depth@0ms` diffs
                 + `bookTicker`: exact top of book in real time, top 20 levels.
  bybit spot/perp `orderbook.50` (20 ms) with `orderbook.1` (10 ms) laid over the
                 top of book, matched by Bybit's cross-depth `seq`
  deribit perp   `book.BTC-PERPETUAL.raw` (every change), change_id gap-checked;
                 falls back to the 100 ms book if raw is refused

Binance spot uses the market-data-only `*.binance.vision` hosts when the main
hosts answer HTTP 451.
"""

import asyncio
import json
import urllib.error
import urllib.request

from . import vol
from .feeds import Feed, Resync

UA = {"User-Agent": "cf-orderbooks"}


def http_json(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=15) as r:
        return json.loads(r.read())


def is_geo_block(e) -> bool:
    return "451" in str(e) or (isinstance(e, urllib.error.HTTPError) and e.code in (403, 451))


# --------------------------------------------------------------------------
class _Binance(Feed):
    name = "binance"
    SYMBOL = "BTCUSDT"
    LABEL = ""
    ENDPOINTS: list[tuple[str, str]] = []  # (ws base, REST snapshot url), tried in order

    def __init__(self, quotes, books):
        self.ep = 0
        super().__init__(quotes, books)

    def make_pairs(self):
        return {self.SYMBOL: self.LABEL}

    def on_error(self, e):
        if is_geo_block(e) and self.ep + 1 < len(self.ENDPOINTS):
            self.ep += 1

    @property
    def b(self):
        return self.book(self.LABEL)

    def streams(self) -> list[str]:
        raise NotImplementedError

    @property
    def url(self):
        return f"{self.ENDPOINTS[self.ep][0]}/stream?streams=" + "/".join(self.streams())

    async def subscribe(self, ws):  # combined-stream URL subscribes for us
        self.buffer, self.synced, self.book_u, self.tick = [], False, None, None
        self.seed = asyncio.create_task(self._seed())

    async def _seed(self):
        snap = await asyncio.to_thread(http_json, self.ENDPOINTS[self.ep][1])
        last = snap["lastUpdateId"]
        self.b.replace(snap["bids"], snap["asks"])
        self.book_u = last
        events, self.buffer = self.buffer, []
        events = [e for e in events if self._newer(e, last)]
        if events and not self._first_ok(events[0], last):
            raise Resync("snapshot older than buffered diffs")
        self.synced = True
        for e in events:
            self._apply_diff(e, check=False)

    def _check_seed(self):
        if self.seed.done() and self.seed.exception():
            e = self.seed.exception()
            self.on_error(e)
            raise Resync(f"snapshot failed: {e!r}")

    def _apply_diff(self, d, check=True):
        if check:
            self._check_chain(d)
        b = self.b
        for p, q in d["b"]:
            b.set_level("bid", p, q)
        for p, q in d["a"]:
            b.set_level("ask", p, q)
        self.book_u = d["u"]
        self._overlay()
        b.touch(d["E"] / 1000)

    def _check_chain(self, d):
        raise NotImplementedError

    # Binance's documented snapshot alignment rules differ for spot and futures
    def _newer(self, e, last):
        return e["u"] > last

    def _first_ok(self, e, last):
        return e["U"] <= last + 1 <= e["u"]

    def _overlay(self):
        t = self.tick
        if t and self.book_u is not None and t["u"] > self.book_u:
            self.b.overlay_top("bid", t["b"], t["B"])
            self.b.overlay_top("ask", t["a"], t["A"])

    def _on_trade(self, d):
        # m = buyer is the maker, so the taker sold
        flags = {}
        if d.get("X") in ("INSURANCE_FUND", "ADL"):  # futures liquidation / auto-deleverage fills
            flags["liquidation"] = d["X"].lower()
        self.trade(self.LABEL, d["p"], d["q"], "sell" if d["m"] else "buy", d["t"], d["T"] / 1000, **flags)

    def _on_ticker(self, d):
        self.tick = d
        if self.synced and d["u"] > (self.book_u or 0):
            self._overlay()
            self.b.touch(d["E"] / 1000 if "E" in d else None)


class BinanceSpot(_Binance):
    LABEL = "BTC/USDT"
    ENDPOINTS = [
        ("wss://stream.binance.com:443", "https://api.binance.com/api/v3/depth?symbol=BTCUSDT&limit=5000"),
        ("wss://data-stream.binance.vision", "https://data-api.binance.vision/api/v3/depth?symbol=BTCUSDT&limit=5000"),
    ]

    def streams(self):
        s = self.SYMBOL.lower()
        return [f"{s}@depth@100ms", f"{s}@bookTicker", f"{s}@trade"]

    def _check_chain(self, d):
        if d["U"] != self.book_u + 1:
            raise Resync(f"depth gap {self.book_u} -> {d['U']}")

    async def handle(self, ws, m):
        stream, d = m.get("stream", ""), m.get("data", {})
        if stream.endswith("@bookTicker"):
            self._on_ticker(d)
        elif d.get("e") == "trade":
            self._on_trade(d)
        elif d.get("e") == "depthUpdate":
            if not self.synced:
                self.buffer.append(d)
                self._check_seed()
            elif d["u"] > self.book_u:
                self._apply_diff(d)


class BinancePerp(_Binance):
    LABEL = "BTCUSDT-PERP"
    ENDPOINTS = [("wss://fstream.binance.com", "https://fapi.binance.com/fapi/v1/depth?symbol=BTCUSDT&limit=1000")]
    PARTIAL_DEPTH = 20

    def __init__(self, quotes, books):
        self.partial = False  # True when the REST snapshot is geo-blocked
        super().__init__(quotes, books)

    def on_error(self, e):
        if is_geo_block(e) and not self.partial:
            self.partial = True
            self.b.max_depth = self.PARTIAL_DEPTH

    def streams(self):
        s = self.SYMBOL.lower()
        out = [f"{s}@depth@0ms", f"{s}@bookTicker", f"{s}@trade"]
        if self.partial:
            out.append(f"{s}@depth{self.PARTIAL_DEPTH}@100ms")
        return out

    async def subscribe(self, ws):
        if not self.partial:
            return await super().subscribe(ws)
        self.buffer, self.synced, self.book_u, self.tick = [], False, None, None

    def _newer(self, e, last):
        return e["u"] >= last

    def _first_ok(self, e, last):
        return e["U"] <= last <= e["u"]

    def _check_chain(self, d):
        if not self.partial and d["pu"] != self.book_u:
            raise Resync(f"depth gap {self.book_u} -> pu {d['pu']}")

    async def handle(self, ws, m):
        stream, d = m.get("stream", ""), m.get("data", {})
        if stream.endswith("@bookTicker"):
            self._on_ticker(d)
            return
        if d.get("e") == "trade":
            self._on_trade(d)
            return
        if d.get("e") != "depthUpdate":
            return
        if self.partial:
            if "@depth20@" in stream or f"@depth{self.PARTIAL_DEPTH}@" in stream:
                # fresh top-20 snapshot; diffs/ticker newer than it are layered on top
                if self.book_u is None or d["u"] >= self.book_u:
                    self.b.replace(d["b"], d["a"])
                    self.book_u = d["u"]
                    self.synced = True
                    self._overlay()
                    self.b.touch(d["E"] / 1000)
            elif self.synced and d["u"] > self.book_u:
                self._apply_diff(d)
            return
        if not self.synced:
            self.buffer.append(d)
            self._check_seed()
        elif d["u"] > self.book_u:
            self._apply_diff(d)


# --------------------------------------------------------------------------
class _Bybit(Feed):
    name = "bybit"
    CATEGORY = ""
    LABEL = ""
    SYMBOL = "BTCUSDT"
    DEPTH = 50  # 50 levels pushes every 20 ms (200: 100 ms, 1000: 200 ms)

    @property
    def url(self):
        return f"wss://stream.bybit.com/v5/public/{self.CATEGORY}"

    def make_pairs(self):
        return {self.SYMBOL: self.LABEL}

    def max_depth(self):
        return self.DEPTH

    async def subscribe(self, ws):
        self.main_seq = None
        self.top = {"b": [], "a": [], "seq": None}
        await ws.send(json.dumps({"op": "subscribe", "args": [
            f"orderbook.{self.DEPTH}.{self.SYMBOL}", f"orderbook.1.{self.SYMBOL}",
            f"publicTrade.{self.SYMBOL}"]}))

    async def keepalive(self, ws):
        while True:
            await asyncio.sleep(20)
            await ws.send(json.dumps({"op": "ping"}))

    def _overlay(self):
        t = self.top
        if t["seq"] is not None and self.main_seq is not None and t["seq"] > self.main_seq:
            b = self.book(self.LABEL)
            if t["b"]:
                b.overlay_top("bid", *t["b"])
            if t["a"]:
                b.overlay_top("ask", *t["a"])

    async def handle(self, ws, m):
        if m.get("success") is False:
            self.last_error = m.get("ret_msg", str(m))
            return
        topic = m.get("topic", "")
        if topic.startswith("publicTrade."):
            for t in m["data"]:  # S = taker side
                flags = {"block_trade": True} if t.get("BT") else {}
                self.trade(self.LABEL, t["p"], t["v"], t["S"].lower(), t["i"], t["T"] / 1000, **flags)
            return
        if not topic.startswith("orderbook."):
            return
        d = m["data"]
        ts = (m.get("cts") or m.get("ts")) / 1000
        b = self.book(self.LABEL)
        if topic.startswith("orderbook.1."):
            # best bid/ask at 10 ms; a missing side means unchanged
            if m["type"] == "snapshot":
                self.top["b"], self.top["a"] = [], []
            if d.get("b"):
                self.top["b"] = d["b"][0]
            if d.get("a"):
                self.top["a"] = d["a"][0]
            self.top["seq"] = d["seq"]
            if self.main_seq is not None and d["seq"] > self.main_seq:
                self._overlay()
                self._publish(b, ts)
            return
        if m["type"] == "snapshot" or d.get("u") == 1:
            b.replace(d["b"], d["a"])
        else:
            for p, q in d["b"]:
                b.set_level("bid", p, q)
            for p, q in d["a"]:
                b.set_level("ask", p, q)
        self.main_seq = d["seq"]
        self._overlay()
        self._publish(b, ts)

    @staticmethod
    def _publish(b, ts):
        bb, ba = b.best_bid(), b.best_ask()
        if bb is None or ba is None or bb < ba:  # skip transient crossed states
            b.touch(ts)


class BybitSpot(_Bybit):
    CATEGORY = "spot"
    LABEL = "BTC/USDT"


class BybitPerp(_Bybit):
    CATEGORY = "linear"
    LABEL = "BTCUSDT-PERP"


# --------------------------------------------------------------------------
class Deribit(Feed):
    """Deribit BTC-PERPETUAL (inverse; sizes in USD), `raw` book with change_id checks."""

    name = "deribit"
    url = "wss://www.deribit.com/ws/api/v2"
    INSTRUMENT = "BTC-PERPETUAL"
    LABEL = "BTC-PERP"

    def __init__(self, quotes, books):
        self.interval = "raw"
        self.trade_interval = "raw"
        super().__init__(quotes, books)

    def make_pairs(self):
        return {self.INSTRUMENT: self.LABEL}

    @property
    def channel(self):
        return f"book.{self.INSTRUMENT}.{self.interval}"

    @property
    def trade_channel(self):
        return f"trades.{self.INSTRUMENT}.{self.trade_interval}"

    async def subscribe(self, ws):
        self.change_id = None
        await ws.send(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "public/set_heartbeat",
                                  "params": {"interval": 30}}))
        await ws.send(json.dumps({"jsonrpc": "2.0", "id": 2, "method": "public/subscribe",
                                  "params": {"channels": [self.channel]}}))
        await ws.send(json.dumps({"jsonrpc": "2.0", "id": 4, "method": "public/subscribe",
                                  "params": {"channels": [self.trade_channel]}}))
        # DVOL: Deribit's 30-day BTC implied volatility index (updates every second)
        await ws.send(json.dumps({"jsonrpc": "2.0", "id": 5, "method": "public/subscribe",
                                  "params": {"channels": ["deribit_volatility_index.btc_usd"]}}))

    async def handle(self, ws, m):
        if m.get("id") == 2:
            if "error" in m or self.channel not in (m.get("result") or []):
                if self.interval == "raw":
                    self.interval = "100ms"
                    raise Resync("raw book refused; using 100ms")
                self.last_error = str(m.get("error", m))[:200]
            return
        if m.get("id") == 4:
            if "error" in m or self.trade_channel not in (m.get("result") or []):
                if self.trade_interval == "raw":
                    self.trade_interval = "100ms"
                    raise Resync("raw trades refused; using 100ms")
                self.last_error = str(m.get("error", m))[:200]
            return
        method = m.get("method")
        if method == "heartbeat":
            if m["params"].get("type") == "test_request":
                await ws.send(json.dumps({"jsonrpc": "2.0", "id": 3, "method": "public/test", "params": {}}))
            return
        if method != "subscription":
            return
        if m["params"]["channel"].startswith("deribit_volatility_index."):
            d = m["params"]["data"]
            vol.IMPLIED["DVOL"] = (d["volatility"], d["timestamp"] / 1000)
            return
        if m["params"]["channel"].startswith("trades."):
            # amount is USD notional (same unit as the book); direction = taker side
            for t in m["params"]["data"]:
                flags = {}
                if t.get("block_trade_id"):
                    flags["block_trade"] = True   # negotiated off-book; can print away from market
                if t.get("liquidation"):
                    flags["liquidation"] = t["liquidation"]
                self.trade(self.LABEL, t["price"], t["amount"], t["direction"], t["trade_id"],
                           t["timestamp"] / 1000, **flags)
            return
        d = m["params"]["data"]
        b = self.book(self.LABEL)
        if d.get("type") == "snapshot":
            b.clear()
        elif self.change_id is not None and d.get("prev_change_id") != self.change_id:
            raise Resync(f"change_id gap {self.change_id} -> {d.get('prev_change_id')}")
        for side, rows in (("bid", d["bids"]), ("ask", d["asks"])):
            for action, price, amount in rows:
                b.set_level(side, price, 0 if action == "delete" else amount)
        self.change_id = d["change_id"]
        b.touch(d["timestamp"] / 1000)


# venue -> feed classes (a venue can have several markets)
EXTRA_VENUES = {
    "binance": [BinanceSpot, BinancePerp],
    "bybit": [BybitSpot, BybitPerp],
    "deribit": [Deribit],
}

# more leading venues (OKX, Bitget, Hyperliquid, Coinbase US perp)
from .feeds_fast import FAST_VENUES  # noqa: E402

EXTRA_VENUES.update(FAST_VENUES)
