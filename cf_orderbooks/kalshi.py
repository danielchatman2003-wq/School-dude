"""Kalshi WebSocket client for the BTC 15-minute markets (series KXBTC15M).

Credentials come from the environment, never from the repo:

    KALSHI_API_KEY_ID        the key id
    KALSHI_PRIVATE_KEY_PATH  path to the private key PEM (Ed25519 or RSA)

Each WebSocket handshake is signed: signature = sign(timestamp_ms + "GET" +
"/trade-api/ws/v2"); Ed25519 keys sign directly, RSA keys use RSA-PSS/SHA-256
(MGF1 SHA-256, salt = digest length), as in Kalshi's API key docs.

The client keeps the live order book of the current 15-minute market (Kalshi
books are bids only: YES bids and NO bids; YES ask = 1 - best NO bid), the
`ticker` and `trade` channels, checks `seq` for gaps (reconnecting for fresh
snapshots), and rolls to the next market as each one closes.
"""

import asyncio
import base64
import json
import os
import time
import urllib.parse
import urllib.request

import websockets
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ed25519, padding, rsa
from sortedcontainers import SortedDict

REST = "https://api.elections.kalshi.com/trade-api/v2"
WS_PATH = "/trade-api/ws/v2"
WS_HOSTS = {
    "shared": "wss://api.elections.kalshi.com" + WS_PATH,
    "dedicated": "wss://external-api-ws.kalshi.com" + WS_PATH,
}
SERIES = "KXBTC15M"
UA = {"User-Agent": "cf-orderbooks"}


# --------------------------------------------------------------------------
class KalshiAuth:
    def __init__(self, key_id=None, key_path=None):
        self.key_id = key_id or os.environ.get("KALSHI_API_KEY_ID")
        key_path = key_path or os.environ.get("KALSHI_PRIVATE_KEY_PATH")
        if not self.key_id or not key_path:
            raise SystemExit("set KALSHI_API_KEY_ID and KALSHI_PRIVATE_KEY_PATH")
        with open(key_path, "rb") as f:
            self.key = serialization.load_pem_private_key(f.read(), password=None)

    def headers(self, method="GET", path=WS_PATH):
        ts = str(int(time.time() * 1000))
        msg = (ts + method + path.split("?")[0]).encode()
        if isinstance(self.key, ed25519.Ed25519PrivateKey):
            sig = self.key.sign(msg)
        elif isinstance(self.key, rsa.RSAPrivateKey):
            sig = self.key.sign(msg, padding.PSS(mgf=padding.MGF1(hashes.SHA256()),
                                                 salt_length=padding.PSS.DIGEST_LENGTH),
                                hashes.SHA256())
        else:
            raise ValueError("unsupported key type")
        return {"KALSHI-ACCESS-KEY": self.key_id,
                "KALSHI-ACCESS-SIGNATURE": base64.b64encode(sig).decode(),
                "KALSHI-ACCESS-TIMESTAMP": ts}


def rest_get(path, params=None):
    url = REST + path + ("?" + urllib.parse.urlencode(params) if params else "")
    with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=10) as r:
        return json.loads(r.read())


def open_markets(series=SERIES):
    """Open markets of the series, soonest close first."""
    ms = rest_get("/markets", {"series_ticker": series, "status": "open", "limit": 20})["markets"]
    return sorted(ms, key=lambda m: m["close_time"])


def iso(s):
    from datetime import datetime
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


# --------------------------------------------------------------------------
class KalshiBook:
    """YES/NO bid ladders for one market, prices in dollars."""

    def __init__(self, ticker, close_ts, strike):
        self.ticker, self.close_ts, self.strike = ticker, close_ts, strike
        self.yes, self.no = SortedDict(), SortedDict()
        self.updates = 0
        self.last_recv = 0.0
        self.last_exch = None
        self.ticker_msg = None
        self.last_trade = None

    def snapshot(self, msg):
        self.yes = SortedDict({float(p): float(q) for p, q in msg.get("yes_dollars_fp", [])})
        self.no = SortedDict({float(p): float(q) for p, q in msg.get("no_dollars_fp", [])})

    def delta(self, msg):
        book = self.yes if msg["side"] == "yes" else self.no
        p = float(msg["price_dollars"])
        q = book.get(p, 0.0) + float(msg["delta_fp"])
        if q <= 1e-9:
            book.pop(p, None)
        else:
            book[p] = q

    def yes_bid(self):
        return self.yes.peekitem(-1)[0] if self.yes else None

    def yes_ask(self):
        return round(1 - self.no.peekitem(-1)[0], 4) if self.no else None

    def yes_mid(self):
        b, a = self.yes_bid(), self.yes_ask()
        return (b + a) / 2 if b is not None and a is not None else None


# --------------------------------------------------------------------------
class KalshiFeed:
    """One authenticated WebSocket connection following the current BTC 15-min market."""

    def __init__(self, auth, host="shared", on_event=None):
        self.auth, self.host, self.url = auth, host, WS_HOSTS[host]
        self.on_event = on_event          # callback(kind, feed, msg, recv_ts)
        self.books: dict[str, KalshiBook] = {}
        self.current: KalshiBook | None = None
        self.connected = False
        self.last_error = ""
        self.msgs = 0
        self.seq = {}
        self.ws = None
        self._id = 0

    def _next_id(self):
        self._id += 1
        return self._id

    async def _pick_markets(self):
        ms = await asyncio.to_thread(open_markets)
        now = time.time()
        live = [m for m in ms if iso(m["close_time"]) > now]
        for m in live[:2]:  # current and next
            if m["ticker"] not in self.books:
                self.books[m["ticker"]] = KalshiBook(m["ticker"], iso(m["close_time"]),
                                                     m.get("floor_strike"))
        self.current = self.books[live[0]["ticker"]] if live else None
        return [m["ticker"] for m in live[:2]]

    async def _roller(self, ws):
        """Add the next market before the current one closes; drop closed ones."""
        while True:
            await asyncio.sleep(2)
            # re-pick when the current market is closing, or when none was open at the
            # last look (the next market opens exactly when the previous one closes)
            if self.current is None or time.time() >= self.current.close_ts - 1:
                try:
                    tickers = await self._pick_markets()
                except Exception as e:  # noqa: BLE001 - REST hiccup: try again in 2 s
                    print(f"kalshi market list failed: {e!r}", flush=True)
                    continue
                new = [t for t in tickers if t not in self.subscribed]
                if new:
                    # a repeated subscribe adds markets to the existing subscriptions
                    await ws.send(json.dumps({"id": self._next_id(), "cmd": "subscribe", "params": {
                        "channels": ["orderbook_delta", "ticker", "trade"], "market_tickers": new}}))
                    self.subscribed.update(new)
                for t in [t for t, b in self.books.items() if b.close_ts < time.time() - 120]:
                    del self.books[t]

    async def run(self):
        backoff = 1
        while True:
            try:
                tickers = await self._pick_markets()
                async with websockets.connect(self.url, additional_headers=self.auth.headers(),
                                              max_size=None, open_timeout=15, close_timeout=1,
                                              ping_interval=None) as ws:
                    self.ws, self.seq, self.sids, self.subscribed = ws, {}, {}, set(tickers)
                    await ws.send(json.dumps({"id": self._next_id(), "cmd": "subscribe", "params": {
                        "channels": ["orderbook_delta", "ticker", "trade"], "market_tickers": tickers}}))
                    self.connected, backoff = True, 1
                    roller = asyncio.create_task(self._roller(ws))
                    try:
                        async for raw in ws:
                            recv = time.time()
                            self.msgs += 1
                            await self._handle(ws, json.loads(raw), recv)
                    finally:
                        roller.cancel()
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001
                self.last_error = f"{type(e).__name__}: {e}"[:200]
            self.connected = False
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30)

    async def _handle(self, ws, m, recv):
        typ = m.get("type")
        if typ == "subscribed":
            self.sids[m["msg"]["channel"]] = m["msg"]["sid"]
            return
        if typ == "error":
            self.last_error = str(m.get("msg"))[:200]
            return
        sid, seq = m.get("sid"), m.get("seq")
        if typ in ("orderbook_snapshot", "orderbook_delta") and seq is not None:
            if sid in self.seq and seq != self.seq[sid] + 1:
                # missed a message: reconnect for fresh snapshots
                raise ConnectionError(f"seq gap on sid {sid}: {self.seq[sid]} -> {seq}")
            self.seq[sid] = seq
        msg = m.get("msg", {})
        b = self.books.get(msg.get("market_ticker"))
        if b is None:
            return
        if typ == "orderbook_snapshot":
            b.snapshot(msg)
        elif typ == "orderbook_delta":
            b.delta(msg)
            b.last_exch = msg.get("ts_ms", 0) / 1000 or None
        elif typ == "ticker":
            b.ticker_msg = msg
        elif typ == "trade":
            b.last_trade = msg
        else:
            return
        b.updates += 1
        b.last_recv = recv
        if self.on_event:
            self.on_event(typ, self, m, recv)


# --------------------------------------------------------------------------
# Kalshi Perps (margin exchange): KXBTCPERP, a BTC perpetual future traded on
# Kalshi itself. Price is USD per contract of 0.0001 BTC; converted to USD per BTC.
from .feeds import Feed, Resync  # noqa: E402

PERP_WS_PATH = "/trade-api/ws/v2/margin"
PERP_WS_URL = "wss://external-api-margin-ws.kalshi.com" + PERP_WS_PATH


class KalshiPerp(Feed):
    """KXBTCPERP order book (every change, seq-checked), trades and ticker."""

    name = "kalshi_perp"
    url = PERP_WS_URL
    ping_interval = None  # Kalshi pings us
    MARKET = "KXBTCPERP"
    LABEL = "BTC-PERP"
    CONTRACT = 0.0001  # BTC per contract

    def __init__(self, quotes, books, auth=None):
        self.auth = auth or KalshiAuth()
        super().__init__(quotes, books)

    def make_pairs(self):
        return {self.MARKET: self.LABEL}

    def connect_kwargs(self):
        return {"additional_headers": self.auth.headers("GET", PERP_WS_PATH)}

    async def subscribe(self, ws):
        self.seq = None
        for i, ch in enumerate(("orderbook_delta", "trade", "ticker"), 1):
            await ws.send(json.dumps({"id": i, "cmd": "subscribe",
                                      "params": {"channels": [ch], "market_tickers": [self.MARKET]}}))

    async def handle(self, ws, m):
        t = m.get("type")
        if t == "error":
            self.last_error = str(m.get("msg"))[:200]
            return
        d = m.get("msg")
        if not isinstance(d, dict):
            return
        k, c = 1 / self.CONTRACT, self.CONTRACT
        if t == "trade":
            flags = {"block_trade": True} if d.get("is_block_trade") else {}
            self.trade(self.LABEL, round(float(d["price"]) * k, 2), float(d["count"]) * c,
                       "buy" if d["taker_side"] == "bid" else "sell", d["trade_id"], d["ts_ms"] / 1000, **flags)
            return
        if t == "ticker":
            self.ticker = d
            return
        b = self.book(self.LABEL)
        if t == "orderbook_snapshot":
            self.seq = m["seq"]
            b.replace(((round(float(p) * k, 2), float(q) * c) for p, q in d.get("bid", [])),
                      ((round(float(p) * k, 2), float(q) * c) for p, q in d.get("ask", [])),
                      m.get("sending_ts_ms", 0) / 1000 or None)
            return
        if t != "orderbook_delta":
            return
        if self.seq is None or m["seq"] != self.seq + 1:
            raise Resync(f"kalshi perp seq gap {self.seq} -> {m['seq']}")
        self.seq = m["seq"]
        b.add_qty("bid" if d["side"] == "bid" else "ask", round(float(d["price"]) * k, 2), float(d["delta"]) * c)
        b.touch(d["ts_ms"] / 1000)


def perp_venues():
    """{"kalshi_perp": [KalshiPerp]} when Kalshi credentials are configured, else {}."""
    import os
    if os.environ.get("KALSHI_API_KEY_ID") and os.environ.get("KALSHI_PRIVATE_KEY_PATH"):
        return {"kalshi_perp": [KalshiPerp]}
    return {}
