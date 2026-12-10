"""More leading BTC venues: OKX, Bitget, Hyperliquid and Coinbase's US perpetual.

Fastest public feeds, measured Dec 2026 from a US cloud server:

  okx spot/perp   `books` (400 levels, 100 ms) + `bbo-tbt` (best bid/ask, 10 ms)
                  laid over the top by seqId; `trades` real time. Perp sizes are
                  contracts of 0.01 BTC and are converted to BTC.
  bitget spot/perp `books` (full, snapshot + updates) + `books1` (best bid/ask on
                  every change) laid over the top by seq; `trade` real time.
  hyperliquid     `l2Book` (20 levels, ~0.5 s) + `bbo` (every change) + `trades`.
                  Its servers are in Tokyo: ~300 ms away from the US.
  coinbase_deriv  Coinbase Derivatives (US-regulated) BTC perpetual-style future
                  `BIP-20DEC30-CDE` on the Advanced Trade feed; 0.01 BTC contracts.

OKX and Bitget are only reachable on port 443 through some proxies
(OKX's documented port 8443 is not), so 443 is used.
"""

import asyncio
import json

from .feeds import Coinbase, Feed, Resync


# --------------------------------------------------------------------------
class _OKX(Feed):
    name = "okx"
    url = "wss://ws.okx.com/ws/v5/public"
    INST = ""
    LABEL = ""
    CT_VAL = 1.0  # BTC per contract

    def make_pairs(self):
        return {self.INST: self.LABEL}

    def max_depth(self):
        return 400

    async def subscribe(self, ws):
        self.seq = None
        self.top = None  # (seqId, bid, bid sz, ask, ask sz)
        await ws.send(json.dumps({"op": "subscribe", "args": [
            {"channel": c, "instId": self.INST} for c in ("books", "bbo-tbt", "trades")]}))

    async def keepalive(self, ws):
        while True:
            await asyncio.sleep(20)
            await ws.send("ping")

    def _overlay(self, b):
        t = self.top
        if t and self.seq is not None and t[0] > self.seq:
            b.overlay_top("bid", t[1], t[2])
            b.overlay_top("ask", t[3], t[4])

    async def handle(self, ws, m):
        if m.get("event") == "error":
            self.last_error = m.get("msg", str(m))
            return
        arg, data = m.get("arg"), m.get("data")
        if not arg or not data:
            return
        ch, k = arg["channel"], self.CT_VAL
        b = self.book(self.LABEL)
        if ch == "trades":
            for t in data:  # side = taker side
                self.trade(self.LABEL, t["px"], float(t["sz"]) * k, t["side"], t["tradeId"], int(t["ts"]) / 1000)
            return
        d = data[0]
        ts = int(d["ts"]) / 1000
        if ch == "bbo-tbt":
            if not d["bids"] or not d["asks"]:
                return
            self.top = (d["seqId"], d["bids"][0][0], float(d["bids"][0][1]) * k,
                        d["asks"][0][0], float(d["asks"][0][1]) * k)
            if self.seq is not None and d["seqId"] > self.seq:
                self._overlay(b)
                b.touch(ts)
            return
        if ch != "books":
            return
        if m.get("action") == "snapshot":
            b.replace(((p, float(q) * k) for p, q, *_ in d["bids"]),
                      ((p, float(q) * k) for p, q, *_ in d["asks"]))
        else:
            if self.seq is None or d["prevSeqId"] != self.seq:
                raise Resync(f"okx {self.INST} seq gap {self.seq} -> {d['prevSeqId']}")
            for p, q, *_ in d["bids"]:
                b.set_level("bid", p, float(q) * k)
            for p, q, *_ in d["asks"]:
                b.set_level("ask", p, float(q) * k)
        self.seq = d["seqId"]
        self._overlay(b)
        b.touch(ts)


class OKXSpot(_OKX):
    INST = "BTC-USDT"
    LABEL = "BTC/USDT"


class OKXPerp(_OKX):
    INST = "BTC-USDT-SWAP"
    LABEL = "BTCUSDT-PERP"
    CT_VAL = 0.01


# --------------------------------------------------------------------------
class _Bitget(Feed):
    name = "bitget"
    url = "wss://ws.bitget.com/v2/ws/public"
    INST_TYPE = ""
    LABEL = ""
    SYMBOL = "BTCUSDT"

    def make_pairs(self):
        return {self.SYMBOL: self.LABEL}

    async def subscribe(self, ws):
        self.seq = None
        self.top = None
        await ws.send(json.dumps({"op": "subscribe", "args": [
            {"instType": self.INST_TYPE, "channel": c, "instId": self.SYMBOL}
            for c in ("books", "books1", "trade")]}))

    async def keepalive(self, ws):
        while True:
            await asyncio.sleep(25)
            await ws.send("ping")

    def _overlay(self, b):
        t = self.top
        if t and self.seq is not None and t[0] > self.seq:
            b.overlay_top("bid", t[1], t[2])
            b.overlay_top("ask", t[3], t[4])

    async def handle(self, ws, m):
        if m.get("event") == "error":
            self.last_error = m.get("msg", str(m))
            return
        arg, data = m.get("arg"), m.get("data")
        if not arg or not data:
            return
        ch = arg["channel"]
        b = self.book(self.LABEL)
        if ch == "trade":
            if m.get("action") == "snapshot":  # recent history
                return
            for t in data:  # side = taker side
                self.trade(self.LABEL, t["price"], t["size"], t["side"], t["tradeId"], int(t["ts"]) / 1000)
            return
        d = data[0]
        ts = int(d["ts"]) / 1000
        if ch == "books1":
            if not d["bids"] or not d["asks"]:
                return
            self.top = (d["seq"], d["bids"][0][0], d["bids"][0][1], d["asks"][0][0], d["asks"][0][1])
            if self.seq is not None and d["seq"] > self.seq:
                self._overlay(b)
                b.touch(ts)
            return
        if ch != "books":
            return
        if m.get("action") == "snapshot":
            b.replace(d["bids"], d["asks"])
        else:
            if self.seq is None:
                raise Resync("bitget update before snapshot")
            for p, q in d["bids"]:
                b.set_level("bid", p, q)
            for p, q in d["asks"]:
                b.set_level("ask", p, q)
        self.seq = d["seq"]
        self._overlay(b)
        bb, ba = b.best_bid(), b.best_ask()
        if bb is not None and ba is not None and bb >= ba:
            raise Resync("bitget book crossed")
        b.touch(ts)


class BitgetSpot(_Bitget):
    INST_TYPE = "SPOT"
    LABEL = "BTC/USDT"


class BitgetPerp(_Bitget):
    INST_TYPE = "USDT-FUTURES"
    LABEL = "BTCUSDT-PERP"


# --------------------------------------------------------------------------
class Hyperliquid(Feed):
    """Hyperliquid BTC perpetual (USDC-settled)."""

    name = "hyperliquid"
    url = "wss://api.hyperliquid.xyz/ws"
    LABEL = "BTC-PERP"
    ping_interval = None

    def make_pairs(self):
        return {"BTC": self.LABEL}

    async def subscribe(self, ws):
        self.book_t = 0
        for typ in ("l2Book", "bbo", "trades"):
            await ws.send(json.dumps({"method": "subscribe", "subscription": {"type": typ, "coin": "BTC"}}))

    async def keepalive(self, ws):
        while True:
            await asyncio.sleep(30)
            await ws.send(json.dumps({"method": "ping"}))

    async def handle(self, ws, m):
        ch, d = m.get("channel"), m.get("data")
        b = self.book(self.LABEL)
        if ch == "trades":
            for t in d:  # side B = buyer was the aggressor
                self.trade(self.LABEL, t["px"], t["sz"], "buy" if t["side"] == "B" else "sell",
                           t["tid"], t["time"] / 1000)
        elif ch == "l2Book":
            bids, asks = d["levels"]
            self.book_t = d["time"]
            b.replace(((x["px"], x["sz"]) for x in bids), ((x["px"], x["sz"]) for x in asks))
            # (replace() already touched the book)
        elif ch == "bbo":
            bid, ask = d["bbo"]
            if bid is None or ask is None or not b.bids or d["time"] < self.book_t:
                return
            b.overlay_top("bid", bid["px"], bid["sz"])
            b.overlay_top("ask", ask["px"], ask["sz"])
            b.touch(d["time"] / 1000)


# --------------------------------------------------------------------------
class CoinbaseDeriv(Coinbase):
    """Coinbase Derivatives (US) BTC perpetual-style future, 0.01 BTC contracts."""

    name = "coinbase_deriv"
    PRODUCT = "BIP-20DEC30-CDE"
    LABEL = "BTC-PERP"
    SIZE_MULT = 0.01

    def make_pairs(self):
        return {self.PRODUCT: self.LABEL}

    def products(self):
        return {self.PRODUCT: self.LABEL}


FAST_VENUES = {
    "okx": [OKXSpot, OKXPerp],
    "bitget": [BitgetSpot, BitgetPerp],
    "hyperliquid": [Hyperliquid],
    "coinbase_deriv": [CoinbaseDeriv],
}
