"""Momentum scalper for Kalshi's 15-minute BTC market (KXBTC15M).

Idea: Coinbase BTC moves (with order flow behind them) show up a moment before Kalshi's
YES/NO book reprices. When Coinbase momentum and OFI agree and the model's fair YES price
has moved past Kalshi's price by more than costs + a margin, get in on that side, then get
out on target, stop, momentum reversal, time limit, or before the close.

Fees: KXBTC15M is fee_type "quadratic" (no maker fees). Takers pay ~0.07 * P * (1 - P)
per contract; resting (maker) orders pay nothing. So:
  --exit  maker (default)  after entry, rest a post-only take-profit order (no fee);
                           stops / time / flatten cancel it and exit IOC as taker
  --entry taker (default)  IOC at the touch: fast, pays the taker fee
  --entry maker            rest post-only at the touch (or improved) in the signal's
                           direction, cancel if not filled within --maker-wait s

  signal   Coinbase mid move over --lookback s (bps) and Coinbase OFI over the same window
  fair     P(final 60 s BRTI average >= strike) from Coinbase mid + EMA basis to Kalshi's
           BRTI, Coinbase realized vol and time to close
  risk     contracts per entry, session max loss (halts entries), orders/minute cap,
           stale-data guard, kill switch (create a file named STOP), flat before close

PAPER by default: IOC orders fill against the live Kalshi book after --latency ms;
resting orders join the back of the queue at their price and fill only once the size
ahead of them has traded (from Kalshi's trade feed), or when a trade goes through them.
LIVE sends real orders (POST/DELETE /portfolio/events/orders) and needs --live AND
--i-understand-real-money.

    export KALSHI_API_KEY_ID=... KALSHI_PRIVATE_KEY_PATH=...
    python scalper.py --log paper.jsonl                 # paper, taker in / maker out
    python scalper.py --entry maker --log paper.jsonl   # paper, maker both ways
"""
import argparse
import asyncio
import http.client
import json
import math
import os
import signal
import socket
import ssl
import statistics
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections import deque
from types import SimpleNamespace

import websockets

import coinbase_obi as cb
import live_ws as kx

TICK = 0.001
# KXBTC15M is "tapered_deci_cent": 0.1c steps below 10c and above 90c, whole cents between
DEFAULT_RANGES = [{"start": "0.0000", "end": "0.1000", "step": "0.0010"},
                  {"start": "0.1000", "end": "0.9000", "step": "0.0100"},
                  {"start": "0.9000", "end": "1.0000", "step": "0.0010"}]


class Grid:
    """The market's valid YES prices, from its price_ranges."""

    def __init__(self, ranges=None):
        ps = set()
        for r in ranges or DEFAULT_RANGES:
            a, b, st = float(r["start"]), float(r["end"]), float(r["step"])
            n = int(round((b - a) / st))
            ps.update(round(a + i * st, 4) for i in range(n + 1))
        self.p = sorted(x for x in ps if 0 < x < 1)

    def snap(self, x, up):
        """Nearest valid price at or above x (up) / at or below x (down)."""
        import bisect
        x = round(x, 6)
        if up:
            i = bisect.bisect_left(self.p, x - 1e-9)
            return self.p[min(i, len(self.p) - 1)]
        i = bisect.bisect_right(self.p, x + 1e-9) - 1
        return self.p[max(i, 0)]

    def move(self, x, ticks):
        """x moved by `ticks` valid steps (+ up, - down), clamped to the grid."""
        import bisect
        x = self.snap(x, ticks < 0)
        i = bisect.bisect_left(self.p, x - 1e-9) + ticks
        return self.p[min(max(i, 0), len(self.p) - 1)]


def taker_fee(p, n, mult=1.0):
    """Kalshi quadratic taker fee, 0.07 * C * P * (1 - P), rounded UP to the cent (conservative)."""
    return math.ceil(0.07 * mult * n * p * (1 - p) * 100 - 1e-9) / 100


def phi(x):
    return 0.5 * (1 + math.erf(x / math.sqrt(2)))


def ts():
    return time.strftime("%H:%M:%S")


# ====================================================================== Coinbase
class Coinbase:
    def __init__(self, product="BTC-USD"):
        self.product = product
        self.book = cb.Book(10)
        self.hist = deque()             # (t, mid, cumulative OFI, cumulative taker net)
        self.taker = 0.0
        self.sec = deque(maxlen=600)    # (second, mid) for realized vol
        self.last = 0.0
        self.wake = None                # asyncio.Event set on every book change

    def mid(self):
        b, a = self.book.bids, self.book.asks
        return (b.keys()[-1] + a.keys()[0]) / 2 if b and a else None

    def window(self, now, lookback):
        """(mid move in bps, OFI in BTC, taker net in BTC) over the last `lookback` seconds."""
        if len(self.hist) < 2:
            return None
        t1, m1, o1, k1 = self.hist[-1]
        for t0, m0, o0, k0 in self.hist:
            if t0 >= now - lookback:
                break
        if t1 - t0 < lookback * 0.5:
            return None
        return (m1 - m0) / m0 * 1e4, o1 - o0, k1 - k0

    def efficiency(self, now, lookback, step=0.25):
        """|net move| / total path length of the mid over `lookback` s, sampled every `step` s.
        ~1 = one clean directional move, ~0 = back-and-forth chop."""
        pts, nxt = [], now - lookback
        for t, mid, _, _ in self.hist:
            if t >= nxt:
                pts.append(mid)
                nxt = t + step
        if len(pts) < 5:
            return None
        path = sum(abs(b - a) for a, b in zip(pts, pts[1:]))
        return abs(pts[-1] - pts[0]) / path if path else 0.0

    def vol(self):
        """Realized $ vol per sqrt(second) from 1 s mid changes (last <= 10 min)."""
        s = list(self.sec)
        d = [b[1] - a[1] for a, b in zip(s, s[1:]) if b[0] - a[0] == 1]
        return statistics.pstdev(d) if len(d) >= 30 else None

    async def run(self):
        while True:
            try:
                async with websockets.connect(cb.URL, ping_interval=10, max_size=2 ** 26) as ws:
                    for ch in ("level2", "market_trades", "heartbeats"):
                        await ws.send(json.dumps({"type": "subscribe", "product_ids": [self.product], "channel": ch}))
                    seq = None
                    self.book = cb.Book(10)
                    self.hist.clear()
                    async for raw in ws:
                        m = json.loads(raw)
                        s = m.get("sequence_num")
                        if s is not None:
                            if seq is not None and s != seq + 1:
                                raise ConnectionError(f"coinbase sequence gap {seq} -> {s}")
                            seq = s
                        now = time.time()
                        ch = m.get("channel")
                        if ch == "l2_data":
                            for ev in m["events"]:
                                if ev["type"] == "snapshot":
                                    self.book.bids.clear(); self.book.asks.clear(); self.book.prev = None  # noqa: E702
                                for u in ev["updates"]:
                                    self.book.apply("bid" if u["side"] == "bid" else "ask",
                                                    u["price_level"], float(u["new_quantity"]))
                                self.book.after_update()
                        elif ch == "market_trades":
                            for ev in m["events"]:
                                if ev["type"] == "update":
                                    for t in ev["trades"]:   # side is the maker's
                                        self.taker += float(t["size"]) * (1 if t["side"] == "SELL" else -1)
                        else:
                            continue
                        mid = self.mid()
                        if mid is None:
                            continue
                        self.last = now
                        self.hist.append((now, mid, self.book.ofi, self.taker))
                        if self.wake:
                            self.wake.set()
                        while self.hist and self.hist[0][0] < now - 90:
                            self.hist.popleft()
                        sec = int(now)
                        if not self.sec or self.sec[-1][0] != sec:
                            self.sec.append((sec, mid))
            except (websockets.exceptions.WebSocketException, OSError, ConnectionError) as e:
                print("coinbase reconnect:", repr(e)[:150])
                await asyncio.sleep(1)


# ====================================================================== Kalshi feed
class KalshiFeed(kx.Feed):
    """live_ws.Feed without its printing; tracks book freshness and forwards trades."""

    def __init__(self, key_id, key):
        a = SimpleNamespace(market=None, raw=False, interval=1e12, book=0, log=None)
        super().__init__(a, key_id, key, None)
        self.last = 0.0
        self.on_roll = None
        self.on_trade = None
        self.final15 = None       # running average of the settlement window (final minute only)
        self.kflow = deque()      # (t, signed taker contracts: + bought YES) in the current market
        self.kmids = deque()      # (t, YES mid) in the current market
        self.wake = None

    async def handle(self, ws, m, raw, now):
        before = self.market["ticker"] if self.market else None
        await super().handle(ws, m, raw, now)
        t = m.get("type")
        if t in ("orderbook_snapshot", "orderbook_delta"):
            self.last = now
            yb, _, ya, _ = self.book.top()
            if yb is not None and ya is not None:
                if before != (self.market["ticker"] if self.market else None):
                    self.kmids.clear()
                mid = (yb + ya) / 2
                if not self.kmids or self.kmids[-1][1] != mid:
                    self.kmids.append((now, mid))
                while self.kmids and self.kmids[0][0] < now - 60:
                    self.kmids.popleft()
            if self.wake:
                self.wake.set()
        elif t == "trade":
            tr = m.get("msg", {})
            if self.market and tr.get("market_ticker") == self.market["ticker"]:
                side = tr.get("taker_outcome_side", tr.get("taker_side"))
                self.kflow.append((now, float(tr.get("count_fp") or 0) * (1 if side == "yes" else -1)))
                while self.kflow and self.kflow[0][0] < now - 60:
                    self.kflow.popleft()
            if self.on_trade:
                self.on_trade(tr)
        elif t == "cfbenchmarks_value" and m.get("msg", {}).get("index_id") == "BRTI":
            body = m["msg"]
            f = body.get("last_60s_windowed_average_15min")
            if f and f.get("value") is not None:
                self.final15 = {"value": float(f["value"]), "n": f.get("window_size") or 0,
                                "end_ms": f.get("window_end_ts_exclusive") or 0, "t": now}
            a60 = body.get("avg_60s_data") or {}
            if a60.get("value") is not None:
                self.avg60 = float(a60["value"])
        after = self.market["ticker"] if self.market else None
        if before and after != before and self.on_roll:
            self.on_roll(before, after)

    async def roll(self, ws):
        before = self.market["ticker"] if self.market else None
        await super().roll(ws)
        after = self.market["ticker"] if self.market else None
        if before and after != before and self.on_roll:
            self.on_roll(before, after)

    def report(self):
        pass

    def taker_flow(self, now, lookback):
        """Net Kalshi taker contracts (+ bought YES) as a share of all taker contracts, -1..1."""
        x = [q for t, q in self.kflow if t >= now - lookback]
        gross = sum(abs(q) for q in x)
        return sum(x) / gross if gross else 0.0

    def kmove(self, now, lookback):
        """Change in the Kalshi YES mid over the last `lookback` s (None until there is history)."""
        if not self.kmids or now - self.kmids[0][0] < lookback * 0.8:
            return None
        ref = self.kmids[0][1]
        for t, mid in self.kmids:
            if t > now - lookback:
                break
            ref = mid
        return self.kmids[-1][1] - ref

    async def forever(self):
        while True:
            try:
                await self.run()
            except (websockets.exceptions.WebSocketException, OSError) as e:
                print("kalshi reconnect:", repr(e)[:150])
                await asyncio.sleep(1)


# ====================================================================== execution
class Order:
    """A resting post-only order. side: 'bid' buys YES, 'ask' sells YES; price is YES $."""

    def __init__(self, ticker, side, price, count, purpose):
        self.ticker, self.side, self.price, self.count, self.purpose = ticker, side, price, count, purpose
        self.id = None
        self.filled = 0.0
        self.fees = 0.0
        self.queue = 0.0        # paper: contracts ahead of us at our price
        self.t = time.time()
        self.done = False


class PaperExec:
    live = False

    def __init__(self, feed, latency):
        self.feed, self.latency = feed, latency
        self.resting = []
        feed.on_trade = self.on_trade

    def _level(self, side, price):
        bk = self.feed.book
        if side == "bid":
            return bk.yes.get(round(price, 4), 0.0)
        return bk.no.get(round(1 - price, 4), 0.0)

    async def ioc(self, ticker, side, price, count, reduce_only=False):
        await asyncio.sleep(self.latency)
        bk = self.feed.book
        if not self.feed.market or self.feed.market["ticker"] != ticker:
            return 0, None, 0.0
        if side == "bid":   # buy YES: YES asks are NO bids at 1 - p, cheapest first
            levels = [(p, q) for p, q in sorted((round(1 - p, 4), q) for p, q in bk.no.items()) if p <= price + 1e-9]
        else:               # sell YES: into YES bids, highest first
            levels = [(p, q) for p, q in sorted(bk.yes.items(), reverse=True) if p >= price - 1e-9]
        got, cost = 0.0, 0.0
        for p, q in levels:
            take = min(q, count - got)
            got += take
            cost += take * p
            if got >= count - 1e-9:
                break
        got = math.floor(got + 1e-9)
        if got <= 0:
            return 0, None, 0.0
        avg = cost / got
        return got, avg, taker_fee(avg, got)

    async def post(self, ticker, side, price, count, purpose):
        await asyncio.sleep(self.latency)
        yb, _, ya, _ = self.feed.book.top()
        if (side == "bid" and ya is not None and price >= ya - 1e-9) or \
           (side == "ask" and yb is not None and price <= yb + 1e-9):
            return None                     # post-only would cross: rejected
        o = Order(ticker, side, price, count, purpose)
        o.id = f"paper-{uuid.uuid4().hex[:8]}"
        o.queue = self._level(side, price)  # join the back of the queue
        self.resting.append(o)
        return o

    def on_trade(self, t):
        """Kalshi public trade: fill resting orders that it reaches."""
        if not self.resting:
            return
        p = float(t.get("yes_price_dollars") or 0)
        n = float(t.get("count_fp") or 0)
        taker = t.get("taker_outcome_side", t.get("taker_side"))
        for o in self.resting:
            if o.done or t.get("market_ticker") != o.ticker:
                continue
            left = o.count - o.filled
            # our ask (sell YES at o.price) is hit by takers buying YES; our bid by takers selling YES
            hits = (o.side == "ask" and taker == "yes" and p >= o.price - 1e-9) or \
                   (o.side == "bid" and taker == "no" and p <= o.price + 1e-9)
            if not hits:
                continue
            if abs(p - o.price) > 1e-9:     # traded through our price: our level is gone
                o.filled += left
            else:
                o.queue -= n
                if o.queue < 0:
                    o.filled += min(left, -o.queue)
                    o.queue = 0
            o.filled = math.floor(o.filled + 1e-9)

    async def poll(self, o):
        return o

    async def cancel(self, o):
        await asyncio.sleep(self.latency)
        o.done = True
        self.resting = [x for x in self.resting if x is not o]
        return o


class LiveExec:
    """Real orders through the Kalshi V2 order endpoints."""

    live = True
    BASE = "/trade-api/v2"

    def __init__(self, key_id, key):
        self.key_id, self.key = key_id, key
        self.conn = None                  # one kept-alive HTTPS connection: no TLS handshake per order
        self.lock = threading.Lock()

    def _connect(self):
        proxy = os.environ.get("HTTPS_PROXY") or os.environ.get("https_proxy")
        ctx = ssl.create_default_context(cafile=os.environ.get("SSL_CERT_FILE"))
        if proxy:
            u = urllib.parse.urlparse(proxy)
            c = http.client.HTTPSConnection(u.hostname, u.port or 80, timeout=5, context=ctx)
            c.set_tunnel(kx.HOST, 443)
        else:
            c = http.client.HTTPSConnection(kx.HOST, 443, timeout=5, context=ctx)
        c.connect()
        c.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        return c

    def warm(self):
        """Open the connection before trading starts (not via balance: that allows 1 call/s)."""
        return self._request("GET", "/portfolio/orders", query={"status": "resting", "limit": "1"})

    def _request(self, method, path, body=None, query=None):
        full = self.BASE + path
        target = full + ("?" + urllib.parse.urlencode(query) if query else "")
        data = json.dumps(body).encode() if body is not None else None
        with self.lock:
            for attempt in (0, 1):
                try:
                    if self.conn is None:
                        self.conn = self._connect()
                    h = kx.auth_headers(self.key_id, self.key, method, full)   # signature excludes the query
                    h["Content-Type"] = "application/json"
                    self.conn.request(method, target, body=data, headers=h)
                    r = self.conn.getresponse()
                    raw = r.read()
                    if r.status >= 400:
                        return r.status, {"error": raw.decode(errors="replace")[:500]}
                    return r.status, json.loads(raw or b"{}")
                except (http.client.HTTPException, OSError):
                    # a kept-alive connection the server closed: reconnect once. A repeated
                    # create carries the same client_order_id, so it cannot double-fill.
                    if self.conn:
                        self.conn.close()
                    self.conn = None
                    if attempt:
                        raise

    def balance(self):
        return self._request("GET", "/portfolio/balance")

    def _create(self, body):
        body = {"client_order_id": str(uuid.uuid4()), "self_trade_prevention_type": "taker_at_cross",
                "cancel_order_on_pause": True, **body}
        return self._request("POST", "/portfolio/events/orders", body)

    async def ioc(self, ticker, side, price, count, reduce_only=False):
        st, r = await asyncio.to_thread(self._create, {
            "ticker": ticker, "side": side, "count": f"{int(count)}.00", "price": f"{price:.4f}",
            "time_in_force": "immediate_or_cancel", "reduce_only": bool(reduce_only)})
        if st not in (200, 201):
            print("ORDER REJECTED", st, r)
            return 0, None, 0.0
        got = float(r.get("fill_count") or 0)
        avg = float(r["average_fill_price"]) if r.get("average_fill_price") else None
        return got, avg, float(r.get("average_fee_paid") or 0) * got

    async def post(self, ticker, side, price, count, purpose):
        st, r = await asyncio.to_thread(self._create, {
            "ticker": ticker, "side": side, "count": f"{int(count)}.00", "price": f"{price:.4f}",
            "time_in_force": "good_till_canceled", "post_only": True})
        if st not in (200, 201):
            if st != 400:
                print("POST REJECTED", st, r)
            return None
        o = Order(ticker, side, price, count, purpose)
        o.id = r["order_id"]
        o.filled = float(r.get("fill_count") or 0)
        return o

    async def poll(self, o):
        st, r = await asyncio.to_thread(self._request, "GET", f"/portfolio/orders/{o.id}")
        if st == 200:
            d = r.get("order", r)
            o.filled = float(d.get("fill_count_fp") or o.filled)
            o.fees = float(d.get("maker_fees_dollars") or 0) + float(d.get("taker_fees_dollars") or 0)
            if d.get("status") in ("canceled", "executed"):
                o.done = True
        return o

    async def cancel(self, o):
        st, r = await asyncio.to_thread(self._request, "DELETE", f"/portfolio/events/orders/{o.id}",
                                        None, {"market_ticker": o.ticker})
        if st in (200, 201) and r.get("reduced_by") is not None:
            o.filled = o.count - float(r["reduced_by"])
        elif st not in (200, 201, 404):
            print("CANCEL FAILED", st, r)
        o.done = True
        await asyncio.sleep(0.3)        # order reads are asynchronous; then confirm fills and fees
        await self.poll(o)
        o.done = True
        return o


# ====================================================================== strategy
class Scalper:
    def __init__(self, a, coin, feed, ex, log):
        self.a, self.coin, self.feed, self.ex, self.log = a, coin, feed, ex, log
        self.pos = 0            # + = long YES contracts, - = long NO contracts
        self.cash = 0.0         # YES-space cash flows for the open position (buy YES = -p)
        self.fees_open = 0.0
        self.entry = None       # average YES price of the open position
        self.entry_t = 0.0
        self.ticker = None
        self.pnl = 0.0          # realized, $ after fees
        self.fees = 0.0
        self.trades = []
        self.entry_order = None  # resting maker entry
        self.exit_order = None   # resting maker take-profit
        self.counted = {}        # order id -> contracts already booked
        self.orders = deque()    # send times, for the rate limit
        self.cooldown_until = 0.0
        self.next_poll = 0.0
        self.halted = None
        self.basis = None        # BRTI - Coinbase mid, EMA
        self.ivol = None         # $ vol per sqrt(s) implied by Kalshi's mid, EMA
        self.ivol_since = None
        self.stop_since = self.flip_since = None
        self.entry_fair = None
        self.best = None          # best mid since entry, in the trade's direction (trailing stop)
        self.last_dir, self.last_dir_t = 0, 0.0
        self.stop_requested = False
        self.last_status = 0.0
        self.sig = {}
        feed.on_roll = self.on_roll

    def grid(self):
        m = self.feed.market or {}
        key = m.get("ticker")
        if getattr(self, "_grid_key", None) != key:
            self._grid_key, self._grid = key, Grid(m.get("price_ranges"))
        return self._grid

    # ------------------------------------------------------------ model
    def settle_dist(self, now):
        """Mean and s.d. of the settlement value: the average of the 60 one-second BRTI prints
        in (close - 60 s, close]. Before the final minute all 60 are still to come; inside it,
        the prints already taken (Kalshi's last_60s_windowed_average_15min) are locked in and
        only the remaining ones move with BTC."""
        m = self.feed.market
        mid = self.coin.mid()
        if not m or mid is None or self.basis is None:
            return None
        S = mid + self.basis
        close = kx.iso(m["close_time"])
        T = close - now
        if T <= 0:
            return None
        sig = self.ivol or max(self.coin.vol() or 0, self.a.min_vol)
        if T > 60:
            return S, sig * math.sqrt(self.eff_t(T)), 0
        f = self.feed.final15
        if f and abs(f["end_ms"] / 1000 - close) < 2 and now - f["t"] < 3:
            n = min(max(int(f["n"]), 0), 60)
            r = 60 - n                       # prints still to come
            mean = (f["value"] * n + S * r) / 60
            # each future print i (1..r) moves with sqrt(i s); their average's variance:
            var = sig ** 2 * r * (r + 1) * (2 * r + 1) / 6 / 3600
            return mean, math.sqrt(var), n
        return S, sig * math.sqrt(self.eff_t(T)), 0     # final-minute data not in yet

    def fair(self, now):
        m = self.feed.market
        d = self.settle_dist(now)
        if not m or d is None or not m.get("floor_strike"):
            return None
        mean, sd, _ = d
        K = float(m["floor_strike"])
        return phi((mean - K) / sd) if sd > 0 else float(mean >= K)

    @staticmethod
    def eff_t(T):
        """Variance time (s) of the settlement value: the average of the last 60 BRTI prints."""
        return (T - 60) + 60 / 3 if T > 60 else T ** 3 / 3 / 3600

    def update_ivol(self, now):
        """Vol implied by Kalshi's own YES mid, smoothed (~--ivol-tau s) so that a fresh
        Coinbase move shows up as edge instead of being absorbed into the vol."""
        m, mid = self.feed.market, self.coin.mid()
        yb, _, ya, _ = self.feed.book.top()
        if not m or mid is None or self.basis is None or yb is None or ya is None or not m.get("floor_strike"):
            return
        p = (yb + ya) / 2
        T = kx.iso(m["close_time"]) - now
        if not 0.03 < p < 0.97 or abs(p - 0.5) < 0.04 or T < 60 or ya - yb > 0.03:
            return               # near 0, 1 or 0.5 the price says little about vol
        z = statistics.NormalDist().inv_cdf(p)
        S, K = mid + self.basis, float(m["floor_strike"])
        if (S - K) * z <= 0:
            return               # market and model disagree on the side of the strike
        sig = (S - K) / z / math.sqrt(self.eff_t(T))
        sig = min(max(sig, self.a.min_vol), 200.0)
        k = 1 - math.exp(-self.a.tick / self.a.ivol_tau)
        if self.ivol is None:
            self.ivol_since = now
        self.ivol = sig if self.ivol is None else self.ivol + k * (sig - self.ivol)

    def update_basis(self):
        b, mid = self.feed.brti5, self.coin.mid()
        if b is None or mid is None:
            return
        k = 1 - math.exp(-self.a.tick / 60)   # ~60 s EMA
        self.basis = b - mid if self.basis is None else self.basis + k * (b - mid - self.basis)

    # ------------------------------------------------------------ bookkeeping
    def write(self, rec):
        if self.log:
            self.log.write(json.dumps({"ts": time.time(), **rec}) + "\n")

    def on_roll(self, old, new):
        if self.pos and self.ticker == old:
            print(f"{ts()} HOLDING TO SETTLEMENT: {old} closed with {'YES' if self.pos > 0 else 'NO'} "
                  f"{abs(self.pos)} @ {self.entry:.4f}; waiting for the result")
            self.write({"src": "held_to_settle", "market": old, "pos": self.pos, "entry": self.entry})
            asyncio.get_running_loop().create_task(self.settle(old, self.pos, self.cash, self.fees_open))
            self.pos, self.cash, self.fees_open, self.entry = 0, 0.0, 0.0, None
            self.best = self.stop_since = self.flip_since = None
        self.entry_order = self.exit_order = None

    async def settle(self, ticker, pos, cash, fees):
        """Book a position held through the close once Kalshi publishes the result
        (YES pays $1, NO pays $0 in YES terms; no fee at settlement)."""
        for _ in range(120):
            await asyncio.sleep(10)
            try:
                m = await asyncio.to_thread(lambda: json.loads(urllib.request.urlopen(
                    f"{kx.REST}/markets/{ticker}", timeout=10).read())["market"])
            except Exception:  # noqa: BLE001
                continue
            if m.get("result") in ("yes", "no"):
                pay = 1.0 if m["result"] == "yes" else 0.0
                pnl = cash + pos * pay - fees
                self.pnl += pnl
                self.trades.append(pnl)
                print(f"{ts()} SETTLED {ticker}: result {m['result'].upper()} -> pnl ${pnl:+.2f} | "
                      f"session ${self.pnl:+.2f} in {len(self.trades)} trades")
                self.write({"src": "trade", "pnl": pnl, "settled": m["result"], "market": ticker, "session": self.pnl})
                if -self.pnl >= self.a.max_loss and not self.halted:
                    self.halted = f"session loss ${-self.pnl:.2f} >= --max-loss ${self.a.max_loss:.2f}"
                    print("HALTED:", self.halted)
                return
        print(f"WARNING: no result for {ticker} after 20 min; not booked")

    def book_fill(self, qty, price, fee, how):
        """qty > 0 bought YES, qty < 0 sold YES."""
        if not qty:
            return
        opening = self.pos == 0 or (self.pos > 0) == (qty > 0)
        if self.pos == 0:
            self.entry_t = time.time()
            self.ticker = self.feed.market["ticker"]
            self.entry_fair = self.sig.get("fair")     # Coinbase fair value when we got in
        self.cash -= qty * price
        self.fees_open += fee
        self.fees += fee
        new = self.pos + qty
        if opening:
            self.entry = (self.entry * abs(self.pos) + price * abs(qty)) / abs(new) if self.pos else price
        self.pos = int(round(new))
        self.write({"src": "fill", "qty": qty, "price": price, "fee": fee, "how": how, "pos": self.pos})
        word = "BUY YES" if qty > 0 else "SELL YES"
        print(f"{ts()} FILL {word} {abs(qty):.0f} @ {price:.4f} ({how}, fee ${fee:.2f}) -> pos {self.pos} | {self.sig_str()}")
        if self.pos == 0:
            pnl = self.cash - self.fees_open
            self.pnl += pnl
            self.trades.append(pnl)
            print(f"{ts()} ROUND TRIP pnl ${pnl:+.2f} | session ${self.pnl:+.2f} in {len(self.trades)} trades")
            self.write({"src": "trade", "pnl": pnl, "held_s": time.time() - self.entry_t, "session": self.pnl})
            self.cash, self.fees_open, self.entry = 0.0, 0.0, None
            self.best = self.stop_since = self.flip_since = None
            self.cooldown_until = time.time() + self.a.cooldown
            if -self.pnl >= self.a.max_loss and not self.halted:
                self.halted = f"session loss ${-self.pnl:.2f} >= --max-loss ${self.a.max_loss:.2f}"
                print("HALTED:", self.halted)

    def sync_order(self, o):
        """Book any new fills on a resting order."""
        if not o:
            return
        done = self.counted.get(o.id, 0.0)
        if o.filled > done:
            n = o.filled - done
            fee_new = max(o.fees - self.counted.get(o.id + ":fee", 0.0), 0.0)
            self.counted[o.id] = o.filled
            self.counted[o.id + ":fee"] = o.fees
            self.book_fill(n if o.side == "bid" else -n, o.price, fee_new, f"maker {o.purpose}")

    # ------------------------------------------------------------ orders
    def can_send(self, now):
        while self.orders and self.orders[0] < now - 60:
            self.orders.popleft()
        return len(self.orders) < self.a.max_orders_per_min

    async def ioc(self, side, price, count, reduce_only, reason):
        self.orders.append(time.time())
        t0 = time.time()
        got, avg, fee = await self.ex.ioc(self.feed.market["ticker"], side, price, count, reduce_only)
        self.write({"src": "ioc", "side": side, "limit": price, "count": count, "filled": got, "avg": avg,
                    "fee": fee, "reason": reason, "live": self.ex.live, "latency_s": time.time() - t0})
        if got:
            self.book_fill(got if side == "bid" else -got, avg, fee, f"taker {reason}")
        return got

    async def post(self, side, price, count, purpose):
        self.orders.append(time.time())
        o = await self.ex.post(self.feed.market["ticker"], side, round(price, 4), count, purpose)
        self.write({"src": "post", "side": side, "price": price, "count": count, "purpose": purpose,
                    "ok": o is not None, "id": o.id if o else None, "queue": o.queue if o else None})
        return o

    async def cancel(self, o):
        if o and not o.done:
            await self.ex.cancel(o)
            self.write({"src": "cancel", "id": o.id, "filled": o.filled})
        self.sync_order(o)

    # ------------------------------------------------------------ breakout signal
    def breakout(self, now):
        """+1 / -1 only on a clean directional break, else 0. All must agree:
        Coinbase moved >= --brk bps over --brk-window s, and the 10 s and 2 s moves point the same way;
        the move was mostly one-directional (efficiency >= --er), not chop;
        Coinbase OFI and Coinbase taker flow over 10 s agree; Kalshi's own taker flow over 10 s
        is not leaning the other way; and we did not just trade the opposite direction."""
        a = self.a
        wl = self.coin.window(now, a.brk_window)
        w10 = self.coin.window(now, 10)
        w2 = self.coin.window(now, a.lookback)
        er = self.coin.efficiency(now, a.brk_window)
        if not wl or not w10 or not w2 or er is None:
            return 0, {}
        info = {"brk": wl[0], "m10": w10[0], "m2": w2[0], "er": er, "ofi10": w10[1], "tk10": w10[2],
                "kflow10": self.feed.taker_flow(now, 10)}
        d = 1 if wl[0] > 0 else -1
        gates = [("move30", abs(wl[0]) >= a.brk), ("move10", d * w10[0] >= a.brk / 3),
                 ("move2", d * w2[0] >= a.fast_bps), ("chop", er >= a.er), ("ofi", d * w10[1] >= a.ofi10),
                 ("cb_takers", d * w10[2] > 0), ("kalshi_flow", d * info["kflow10"] >= -a.kflow_against),
                 ("flip", not (self.last_dir == -d and now - self.last_dir_t < a.flip_window))]
        fail = next((n for n, g in gates if not g), None)
        # trend projection: expect --carry of the last --brk-window move to continue
        mid = self.coin.mid()
        info["proj"] = a.carry * mid * wl[0] / 1e4 if mid else 0.0
        info["fail"] = fail or "-"
        self.sig.update({k: v for k, v in info.items()})
        return (0 if fail else d), info

    def scalp_dir(self, now):
        """+1 / -1 when Kalshi's own YES price is running: mid moved >= --k-move over --k-window s,
        Kalshi takers lean the same way, and Coinbase over 10 s is not against it."""
        a = self.a
        km = self.feed.kmove(now, a.k_window)
        kf = self.feed.taker_flow(now, a.k_window)
        w10 = self.coin.window(now, 10)
        cb = w10[0] if w10 else 0.0
        self.sig.update({"kmove": km if km is not None else 0, "kflow5": kf, "cb10": cb})
        if km is None:
            return 0
        d = 1 if km >= a.k_move - 1e-9 else -1 if km <= -a.k_move + 1e-9 else 0
        if d and d * kf >= a.k_flow and d * cb >= -a.cb_against:
            return d
        return 0

    def fair_trend(self, now, proj):
        """Fair YES if BTC keeps going by `proj` $ (the breakout's projected continuation).
        Inside the final minute only the prints still to come feel it."""
        m, dist = self.feed.market, self.settle_dist(now)
        if not m or dist is None or not m.get("floor_strike"):
            return None
        mean, sd, n = dist
        mean += proj * (60 - n) / 60
        K = float(m["floor_strike"])
        return phi((mean - K) / sd) if sd > 0 else float(mean >= K)

    # ------------------------------------------------------------ main loop
    def sig_str(self):
        if self.a.mode == "scalp":
            s = self.sig
            return (f"kmove {s.get('kmove', 0):+.3f} kflow {s.get('kflow5', 0):+.2f} cb10 {s.get('cb10', 0):+.1f}bp "
                    f"| CB mom {s.get('mom', 0):+.1f}bp")
        return self._sig_str()

    def _sig_str(self):
        s = self.sig
        if "brk" in s:
            return (f"30s {s['brk']:+.1f}bp 10s {s['m10']:+.1f} 2s {s['m2']:+.1f} eff {s['er']:.2f} "
                    f"ofi10 {s['ofi10']:+.2f} kflow {s['kflow10']:+.2f} | fair {s.get('fair', 0):.3f} "
                    f"trend {s.get('fair_trend', 0):.3f} | blocked by {s.get('fail', '-')}")
        return (f"mom {s.get('mom', 0):+.1f}bp ofi {s.get('ofi', 0):+.2f} taker {s.get('taker', 0):+.2f} "
                f"fair {s.get('fair', 0):.4f}")

    async def step(self, now):
        a, feed = self.a, self.feed
        self.update_basis()
        self.update_ivol(now)
        if os.path.exists(a.kill_file) and not self.halted:
            self.halted = f"kill file {a.kill_file} present"
            print("HALTED:", self.halted)
        m = feed.market
        w = self.coin.window(now, a.lookback)
        fair = self.fair(now)
        yb, ybq, ya, yaq = feed.book.top()
        if w:
            self.sig = {"mom": w[0], "ofi": w[1], "taker": w[2], "fair": fair or 0}
        bk = self.breakout(now) if a.mode == "breakout" and w else (0, {})
        sd_ = self.scalp_dir(now) if a.mode == "scalp" else 0
        if bk[1]:
            ft = self.fair_trend(now, bk[1]["proj"])
            self.sig["fair_trend"] = ft if ft is not None else 0
        if now - self.last_status >= a.status:
            self.last_status = now
            self.status(now, fair, yb, ya)
        if not m or fair is None or yb is None or ya is None or not w:
            return
        T = kx.iso(m["close_time"]) - now
        mom, ofi, _ = w

        # ---------------- resting orders: pick up fills
        if (self.entry_order or self.exit_order) and now >= self.next_poll:
            self.next_poll = now + (a.poll if self.ex.live else 0)
            for o in (self.entry_order, self.exit_order):
                if o:
                    await self.ex.poll(o)
                    self.sync_order(o)
            if self.exit_order and (self.exit_order.done or self.exit_order.filled >= self.exit_order.count):
                self.exit_order = None

        # ---------------- maker entry in progress
        if self.entry_order and a.mode == "scalp":
            o = self.entry_order
            d = 1 if o.side == "bid" else -1
            touch = yb if d > 0 else ya
            if o.filled >= o.count or o.done:
                self.entry_order = None            # filled: exits take over next pass
                if o.filled < o.count:
                    self.sync_order(o)
                return
            gone = sd_ != d
            self.flip_since = (self.flip_since or now) if gone else None
            if (gone and now - self.flip_since >= a.confirm) or T < a.no_entry_last or self.halted \
                    or now - o.t > a.maker_wait:
                await self.cancel(o)
                self.entry_order = None
                self.flip_since = None
                return
            # re-peg to the touch when it runs away from us (throttled)
            if d * (touch - o.price) > 1e-9 and now - o.t >= a.repeg and not o.filled and self.can_send(now):
                await self.cancel(o)
                self.entry_order = None
                if not self.pos and a.pmin <= touch <= a.pmax:
                    self.entry_order = await self.post(o.side, touch, a.size, "entry")
            return

        if self.entry_order and a.mode == "breakout":
            o = self.entry_order
            d = 1 if o.side == "bid" else -1
            if o.filled >= o.count or o.done:
                self.entry_order = None
                return
            ft = self.sig.get("fair_trend") or fair
            touch = yb if d > 0 else ya
            still = d * (ft - o.price) >= a.edge and bk[0] != -d
            if not still or now - o.t > a.maker_wait or T < a.no_entry_last or self.halted:
                await self.cancel(o)
                self.entry_order = None
                if not self.pos:
                    self.cooldown_until = now + a.cooldown
                return
            # Kalshi starts repricing toward us: move our bid/offer up with the touch while the edge holds
            if d * (touch - o.price) > 1e-9 and now - o.t >= a.repeg and not o.filled \
                    and d * (ft - touch) >= a.edge and self.can_send(now):
                await self.cancel(o)
                self.entry_order = None
                if not self.pos and o.filled == 0:
                    self.entry_order = await self.post(o.side, touch, a.size, "entry")
            return

        if self.entry_order:
            o = self.entry_order
            d = 1 if o.side == "bid" else -1
            still = d * mom > 0 and d * (fair - o.price) >= a.edge
            if o.filled >= o.count or now - o.t > a.maker_wait or not still or T < a.no_entry_last or self.halted:
                await self.cancel(o)
                self.entry_order = None
                if not self.pos:
                    self.cooldown_until = now + a.cooldown
            return

        # ---------------- open position: exits
        if self.pos:
            if m["ticker"] != self.ticker:
                return
            d = 1 if self.pos > 0 else -1
            px = yb if d > 0 else ya                    # where a taker exit fills now
            move = d * (px - self.entry)
            mid_move = d * ((yb + ya) / 2 - self.entry)   # stops use the mid: one-tick spread blips don't count
            held = now - self.entry_t
            ymid = (yb + ya) / 2
            self.best = ymid if self.best is None else (max(self.best, ymid) if d > 0 else min(self.best, ymid))
            if a.mode == "breakout":
                # Kalshi reprices slowly: judge the trade on Coinbase, not on Kalshi's wiggles.
                # Stop only when Coinbase-based fair value says the trade is wrong; exit on a
                # reversal only once the whole 30 s break has turned.
                ref = self.entry_fair if self.entry_fair is not None else self.entry
                stop_now = d * (fair - ref) <= -a.fair_stop   # Coinbase moved against us since entry
                w30 = self.coin.window(now, a.brk_window)
                w10 = self.coin.window(now, 10)
                flip_now = (held >= a.min_hold and w30 is not None and w10 is not None
                            and d * w30[0] <= 0 and d * w10[0] <= -a.rev_bps)
            elif a.mode == "scalp":
                stop_now = mid_move <= -a.stop
                km = self.feed.kmove(now, a.k_window)
                flip_now = held >= a.min_hold and km is not None and d * km <= -a.k_move
            else:
                stop_now = mid_move <= -a.stop
                flip_now = held >= a.min_hold and d * mom <= -a.mom * a.reverse
            self.stop_since = (self.stop_since or now) if stop_now else None
            self.flip_since = (self.flip_since or now) if flip_now else None
            reason = None
            if T < a.settle_hold:
                return               # final stretch: the average is locking in; ride it to settlement
            if T < a.flatten:
                reason = "flatten before close"
            elif mid_move <= -a.hard_stop:
                reason = "hard stop"
            elif stop_now and now - self.stop_since >= a.confirm:
                reason = "coinbase stop" if a.mode == "breakout" else "stop"
            elif flip_now and now - self.flip_since >= a.confirm:
                reason = "trend reversed" if a.mode == "breakout" else "momentum flipped"
            elif held >= a.max_hold + (a.be_wait if a.mode == "scalp" else 0):
                reason = "time"
            elif self.halted:
                reason = "halted"
            elif a.exit == "taker" and (move >= a.target or d * (fair - px) <= a.exit_edge):
                reason = "target" if move >= a.target else "fair caught up"
            if reason:
                if self.exit_order:
                    await self.cancel(self.exit_order)
                    self.exit_order = None
                if self.pos and self.can_send(now):
                    lim = self.grid().move(px, -d * a.exit_slip)
                    await self.ioc("ask" if d > 0 else "bid", lim, abs(self.pos), True, reason)
                return
            if a.exit == "maker":
                tgt = a.target
                if a.mode == "scalp" and held >= a.max_hold:
                    tgt = 0.0                         # out of time: offer it back at entry, still as maker
                want = self.grid().snap(self.entry + d * tgt, d > 0)   # ask rounds up, bid down
                if a.mode == "breakout" and not a.tp_fixed:
                    # wait for Kalshi to reprice to us: rest the take-profit at the trend fair value
                    # (where Coinbase says Kalshi is going), never closer than --target
                    ft = self.sig.get("fair_trend") or fair
                    goal = max(self.entry + a.target, ft) if d > 0 else min(self.entry - a.target, ft)
                    goal = self.grid().snap(goal, d > 0)
                    o = self.exit_order
                    if o is None or (abs(goal - o.price) >= 0.02 - 1e-9 and now - o.t >= a.tp_every):
                        want = goal
                    else:
                        want = o.price
                o = self.exit_order
                if o and (o.count - o.filled != abs(self.pos) or abs(o.price - want) > 1e-9):
                    await self.cancel(o)            # size or price changed: re-place
                    self.exit_order = o = None
                if not o and self.pos and self.can_send(now):
                    self.exit_order = await self.post("ask" if d > 0 else "bid", want, abs(self.pos), "exit")
                    if self.exit_order is None:     # target already marketable: take it
                        await self.ioc("ask" if d > 0 else "bid", want, abs(self.pos), True, "target")
            return

        # ---------------- flat: entries
        stale = now - self.coin.last > a.stale or now - feed.last > a.stale
        if self.halted or stale or now < self.cooldown_until or not self.can_send(now):
            return
        if a.mode == "scalp":
            if T < a.no_entry_last or T > 900 - a.no_entry_first or ya - yb > a.max_spread or not sd_:
                return
            px = yb if sd_ > 0 else ya            # join the touch behind the move: fills on the pullback
            if not a.pmin <= px <= a.pmax:
                return
            print(f"{ts()} SIGNAL {'YES' if sd_ > 0 else 'NO'} maker @ {px:.4f} | {self.sig_str()}")
            self.write({"src": "signal", "dir": sd_, "price": px, **self.sig})
            self.entry_order = await self.post("bid" if sd_ > 0 else "ask", px, a.size, "entry")
            self.flip_since = None
            if not self.entry_order:
                self.cooldown_until = now + a.cooldown
            return
        if self.ivol_since is None or now - self.ivol_since < a.ivol_warmup:
            return               # fair value not calibrated to Kalshi yet
        if T < a.no_entry_last or T > 900 - a.no_entry_first or ya - yb > a.max_spread:
            return
        if a.mode == "breakout":
            d, info = bk
        else:
            d = 1 if (mom >= a.mom and ofi >= a.ofi) else -1 if (mom <= -a.mom and ofi <= -a.ofi) else 0
            info = {}
        if not d:
            return
        if a.entry == "taker":
            px, depth = (ya, yaq) if d > 0 else (yb, ybq)
            if not a.pmin <= px <= a.pmax:
                return
            f_used = self.sig.get("fair_trend", fair) if a.mode == "breakout" else fair
            edge = d * (f_used - px) - taker_fee(px, a.size) / a.size
            count = int(min(a.size, depth or 0)) if a.mode == "fast" else a.size
            if edge >= a.edge and count >= 1:
                if a.mode == "breakout":
                    # limit at the worst price that still leaves --edge after the fee: the IOC
                    # takes every level up to there in one shot
                    worst = f_used - d * (a.edge + taker_fee(px, a.size) / a.size)
                    lim = self.grid().snap(worst, d < 0)
                    lim = max(lim, px) if d > 0 else min(lim, px)
                else:
                    lim = self.grid().move(px, d * a.slip)
                why = " ".join(f"{k} {v:+.2f}" for k, v in info.items() if isinstance(v, (int, float)))
                print(f"{ts()} SIGNAL {'YES' if d > 0 else 'NO'} taker, edge {edge:+.4f} | {why}")
                self.write({"src": "signal", "dir": d, "edge": edge, "price": px, "fair": fair, **info})
                self.last_dir, self.last_dir_t = d, now
                if await self.ioc("bid" if d > 0 else "ask", lim, count, False, f"entry edge {edge:+.4f}") == 0:
                    self.cooldown_until = now + a.cooldown
        else:
            # rest inside the spread if there is room, else join the touch
            g = self.grid()
            px = g.move(yb, a.improve) if d > 0 else g.move(ya, -a.improve)
            px = min(px, g.move(ya, -1)) if d > 0 else max(px, g.move(yb, 1))
            if not a.pmin <= px <= a.pmax:
                return
            f_used = (self.sig.get("fair_trend") or fair) if a.mode == "breakout" else fair
            edge = d * (f_used - px)
            if edge >= a.edge:
                self.last_dir, self.last_dir_t = d, now
                print(f"{ts()} SIGNAL {'YES' if d > 0 else 'NO'} maker @ {px:.4f}, edge {edge:+.4f}")
                self.entry_order = await self.post("bid" if d > 0 else "ask", px, a.size, "entry")
                if not self.entry_order:
                    self.cooldown_until = now + a.cooldown

    def status(self, now, fair, yb, ya):
        m = self.feed.market
        T = kx.iso(m["close_time"]) - now if m else 0
        pos = f"{'YES' if self.pos > 0 else 'NO'} {abs(self.pos)} @ {self.entry:.4f}" if self.pos else "flat"
        rest = "".join(f" [{o.purpose} {o.side} {o.price:.4f} {o.filled:.0f}/{o.count}]"
                       for o in (self.entry_order, self.exit_order) if o)
        f = lambda v, s: format(v, s) if v is not None else "-"  # noqa: E731
        sd = self.settle_dist(now)
        settle = f"settle {sd[0]:,.2f}±{sd[1]:.0f}" + (f" ({sd[2]}/60 in)" if sd[2] else "") if sd else "settle -"
        print(f"{ts()} {m['ticker'] if m else '-'} {T:4.0f}s | {settle} avg60 {f(self.feed.avg60, ',.2f')} | CB {f(self.coin.mid(), ',.2f')} "
              f"BRTI {f(self.feed.brti5, ',.2f')} K {m.get('floor_strike') if m else '-'} | YES {f(yb, '.4f')}/"
              f"{f(ya, '.4f')} fair {f(fair, '.4f')} ivol {f(self.ivol, '.1f')} | {self.sig_str()} | {pos}{rest} | "
              f"pnl ${self.pnl:+.2f} ({len(self.trades)}){' HALTED: ' + self.halted if self.halted else ''}")
        self.write({"src": "status", "market": m["ticker"] if m else None, "T": T, "cb_mid": self.coin.mid(),
                    "brti": self.feed.brti5, "basis": self.basis, "yes_bid": yb, "yes_ask": ya, "fair": fair, "ivol": self.ivol, "avg60": self.feed.avg60,
                    "settle_mean": sd[0] if sd else None, "settle_sd": sd[1] if sd else None,
                    "settle_n": sd[2] if sd else None,
                    **self.sig, "pos": self.pos, "pnl": self.pnl})

    async def loop(self, end):
        """Runs the strategy on every Coinbase or Kalshi book change (and at least every --tick s)."""
        wake = asyncio.Event()
        self.coin.wake = self.feed.wake = wake
        while time.time() < end and not self.stop_requested:
            try:
                await asyncio.wait_for(wake.wait(), timeout=self.a.tick)
            except asyncio.TimeoutError:
                pass
            wake.clear()
            try:
                await self.step(time.time())
            except Exception as e:  # noqa: BLE001  keep running; log it
                print("step error:", repr(e))
                self.write({"src": "error", "error": repr(e)})

    async def shutdown(self):
        for o in (self.entry_order, self.exit_order):
            if o:
                await self.cancel(o)
        self.entry_order = self.exit_order = None
        if self.pos and self.feed.market:
            yb, _, ya, _ = self.feed.book.top()
            d = 1 if self.pos > 0 else -1
            px = yb if d > 0 else ya
            if px is not None:
                lim = self.grid().move(px, -d * self.a.exit_slip)
                await self.ioc("ask" if d > 0 else "bid", lim, abs(self.pos), True, "shutdown")

    def summary(self):
        t = self.trades
        wins = [x for x in t if x > 0]
        print(f"\n{'LIVE' if self.ex.live else 'PAPER'} summary: {len(t)} round trips, pnl ${self.pnl:+.2f} after "
              f"${self.fees:.2f} fees, win rate {len(wins) / len(t) * 100 if t else 0:.0f}%, "
              f"avg ${statistics.mean(t) if t else 0:+.3f}/trip, open position {self.pos}")
        self.write({"src": "summary", "trips": len(t), "pnl": self.pnl, "fees": self.fees, "wins": len(wins),
                    "open_pos": self.pos})


async def main(a):
    key_id, key = kx.load_key()
    feed = KalshiFeed(key_id, key)
    if a.live:
        if not a.i_understand_real_money:
            raise SystemExit("--live also needs --i-understand-real-money")
        ex = LiveExec(key_id, key)
        st, bal = await asyncio.to_thread(ex.balance)
        print("LIVE MODE - real orders. balance:", st, bal)
        if st != 200:
            raise SystemExit("could not read the balance; not starting live")
    else:
        ex = PaperExec(feed, a.latency / 1000)
    coin = Coinbase()
    log = open(a.log, "a", buffering=1) if a.log else None
    bot = Scalper(a, coin, feed, ex, log)
    bot.write({"src": "config", **vars(a)})
    print(f"{'LIVE' if a.live else 'PAPER'} scalper | entry {a.entry}, exit {a.exit} | size {a.size}, "
          f"max loss ${a.max_loss} | edge {a.edge}, momentum {a.mom}bp/{a.lookback}s, OFI {a.ofi} BTC | "
          f"create a file named '{a.kill_file}' to stop entries")
    if a.live:
        st, _ = await asyncio.to_thread(ex.warm)
        print("order connection open:", st)
    end = time.time() + a.seconds if a.seconds else float("inf")

    def request_stop():
        print("stop requested: cancelling resting orders and closing any position")
        bot.stop_requested = True
    loop = asyncio.get_running_loop()
    for sg in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sg, request_stop)
    tasks = [asyncio.create_task(coin.run()), asyncio.create_task(feed.forever())]
    try:
        await asyncio.sleep(a.warmup)
        await bot.loop(end)
    finally:
        try:
            await bot.shutdown()
        finally:
            for t in tasks:
                t.cancel()
            bot.summary()


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    g = ap.add_argument_group("signal")
    g.add_argument("--mode", choices=["breakout", "fast", "scalp"], default="breakout",
                   help="breakout: only clean directional breaks (default); fast: the original 2 s trigger")
    g.add_argument("--brk", type=float, default=8.0, help="breakout: min Coinbase move over --brk-window, bps")
    g.add_argument("--brk-window", type=float, default=30.0, help="breakout: s")
    g.add_argument("--fast-bps", type=float, default=1.5, help="breakout: the last --lookback s must still move this way, bps")
    g.add_argument("--er", type=float, default=0.5, help="breakout: min efficiency (net/path) of the move, 0..1")
    g.add_argument("--ofi10", type=float, default=1.0, help="breakout: min Coinbase OFI over 10 s with the move, BTC")
    g.add_argument("--kflow-against", type=float, default=0.2,
                   help="breakout: max net Kalshi taker flow against us over 10 s, as a share of volume (0..1)")
    g.add_argument("--flip-window", type=float, default=60, help="breakout: no entry against the last signal within N s")
    g.add_argument("--carry", type=float, default=0.5,
                   help="breakout: fraction of the last --brk-window move expected to continue (trend drift)")
    g.add_argument("--lookback", type=float, default=2.0, help="momentum window, s")
    g.add_argument("--mom", type=float, default=3.0, help="min Coinbase move over the window, bps")
    g.add_argument("--ofi", type=float, default=0.5, help="min Coinbase OFI over the window, BTC")
    g.add_argument("--edge", type=float, default=0.02, help="min fair-vs-price edge after costs, YES $")
    g.add_argument("--min-vol", type=float, default=2.0, help="floor on $ vol per sqrt(s)")
    g.add_argument("--ivol-tau", type=float, default=60, help="smoothing of Kalshi-implied vol, s")
    g.add_argument("--ivol-warmup", type=float, default=30, help="no entries until implied vol has run N s")
    g = ap.add_argument_group("orders")
    g.add_argument("--entry", choices=["taker", "maker"], default="taker")
    g.add_argument("--exit", choices=["maker", "taker"], default="maker")
    g.add_argument("--improve", type=int, default=1, help="maker entry: ticks inside the touch when room")
    g.add_argument("--maker-wait", type=float, default=2.0, help="maker entry: cancel after N s unfilled")
    g.add_argument("--k-window", type=float, default=5.0, help="scalp: Kalshi momentum window, s")
    g.add_argument("--k-move", type=float, default=0.02, help="scalp: min Kalshi YES mid move over the window, $")
    g.add_argument("--k-flow", type=float, default=0.2, help="scalp: min Kalshi taker share leaning with the move")
    g.add_argument("--cb-against", type=float, default=2.0, help="scalp: skip if Coinbase 10 s move is this many bps against")
    g.add_argument("--repeg", type=float, default=0.5, help="scalp: re-peg the entry to the touch after N s")
    g.add_argument("--be-wait", type=float, default=10.0, help="scalp: after --max-hold, offer at entry for N s, then taker out")
    g.add_argument("--slip", type=int, default=1, help="taker entry limit = touch +/- N ticks")
    g.add_argument("--exit-slip", type=int, default=3, help="taker exit limit = touch -/+ N ticks")
    g = ap.add_argument_group("exits")
    g.add_argument("--target", type=float, default=0.06, help="take profit, YES $")
    g.add_argument("--stop", type=float, default=0.03, help="stop loss on the YES mid, $ (held --confirm s)")
    g.add_argument("--hard-stop", type=float, default=0.10, help="immediate stop on the YES mid, $")
    g.add_argument("--confirm", type=float, default=0.5, help="s a stop / momentum flip must persist")
    g.add_argument("--min-hold", type=float, default=3.0, help="no momentum-flip exit before N s")
    g.add_argument("--trail", type=float, default=0.03, help="breakout: exit when the YES mid gives back this much from its best, $")
    g.add_argument("--trail-lock", type=float, default=1.0, help="breakout: trailing stop applies while profit <= this, $ (1 = always)")
    g.add_argument("--fair-stop", type=float, default=0.03, help="breakout: stop when Coinbase fair value is this far against entry, $")
    g.add_argument("--tp-fixed", action="store_true", help="breakout: take profit exactly --target from entry")
    g.add_argument("--tp-every", type=float, default=1.0, help="breakout: move the take-profit to the trend fair at most every N s")
    g.add_argument("--rev-bps", type=float, default=4.0, help="breakout: exit when Coinbase moves this much against us over 10 s")
    g.add_argument("--exit-edge", type=float, default=0.0, help="taker exit: when fair - price <= this")
    g.add_argument("--reverse", type=float, default=1.0, help="exit when momentum reverses by this x --mom")
    g.add_argument("--max-hold", type=float, default=90, help="s")
    g.add_argument("--flatten", type=float, default=0, help="be flat this many s before close (0 = off)")
    g.add_argument("--settle-hold", type=float, default=60,
                   help="in the last N s, hold to settlement: no exits (the 60 s average is locking in)")
    g = ap.add_argument_group("filters")
    g.add_argument("--no-entry-last", type=float, default=3, help="no entries in the last N s")
    g.add_argument("--no-entry-first", type=float, default=30, help="no entries in the first N s")
    g.add_argument("--pmin", type=float, default=0.10)
    g.add_argument("--pmax", type=float, default=0.90)
    g.add_argument("--max-spread", type=float, default=0.02)
    g.add_argument("--stale", type=float, default=1.5, help="no entries if a feed is quiet this long, s")
    g = ap.add_argument_group("risk")
    g.add_argument("--size", type=int, default=5, help="contracts per entry")
    g.add_argument("--max-loss", type=float, default=5.0, help="halt entries after this session loss, $")
    g.add_argument("--max-orders-per-min", type=int, default=30)
    g.add_argument("--cooldown", type=float, default=3.0, help="s after each round trip")
    g.add_argument("--kill-file", default="STOP")
    g.add_argument("--live", action="store_true", help="send REAL orders")
    g.add_argument("--i-understand-real-money", action="store_true")
    g = ap.add_argument_group("run")
    g.add_argument("--latency", type=float, default=60, help="paper: ms before an order reaches the book")
    g.add_argument("--poll", type=float, default=0.4, help="live: s between resting-order status checks")
    g.add_argument("--seconds", type=float, default=0, help="0 = until stopped")
    g.add_argument("--warmup", type=float, default=5, help="s of data before trading")
    g.add_argument("--tick", type=float, default=0.02, help="strategy loop period, s")
    g.add_argument("--status", type=float, default=5, help="status line every N s")
    g.add_argument("--log")
    try:
        asyncio.run(main(ap.parse_args()))
    except KeyboardInterrupt:
        pass
