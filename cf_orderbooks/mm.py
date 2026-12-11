"""Market maker for Kalshi's 15-minute BTC markets (KXBTC15M).

DECISIONS USE ONLY OUR OWN FEEDS:
  * our BRTI replica (brti.py) built live from the 7 CF constituent exchange books
  * the fast price: our lead exchanges (Kalshi BTC perp, Binance, Bybit, Coinbase,
    OKX) each corrected by its running premium to our BRTI replica
  * our realized volatility of the replica
From Kalshi we read only what we trade against: the market's order book, its
strike and close time, and our own orders / fills / position.

Every 50 ms:
  1. GUARDS - every input must be live. If any is stale, all orders are cancelled
     and nothing is quoted until it is live again:
       replica updated < 0.5 s ago from >= 5 CF exchanges; >= 5 CF books updated in
       the last 2 s; >= 3 lead books updated in the last 1 s; Kalshi market feed
       connected with a message in the last 10 s; Kalshi messages arriving < 0.5 s
       after their timestamp; this program's loop not running late (> 0.1 s);
       private order feed connected (live mode).
  1b. CALIBRATION - at every market open Kalshi sets the strike = the official
     60 s BRTI average. We compare our replica's own 60 s average for that same
     minute with it; the median of the last few differences is our replica's bias
     and is removed. No quoting until the first calibration is done.
  2. FAIR - P(YES) = P(60 s average of BRTI before close >= strike), using the
     replica's own one-second values for the part of the window already seen,
     the fast price for where BRTI is now, and our realized vol.
  3. QUOTE - bid = fair - edge, ask = fair + edge, shifted against our inventory;
     post-only (we never take, so no fees on this series), never crossing
     Kalshi's book (our own orders excluded); one side is dropped at the position
     limit; nothing in the last `--stop-before` seconds or outside 0.10-0.90.
  4. ORDERS - create / amend / cancel so resting orders match the quote. Every
     order expires on Kalshi's side after `--ttl` seconds unless refreshed, so a
     crash cannot leave stale orders working. All orders are cancelled on exit.

RISK: max contracts per order, max position per market, and a session loss limit
(realized + open positions valued at fair) that cancels everything and stops.

MODES:
  default  PAPER: same live data and decisions; orders are logged, not sent.
           Fills are simulated only when a Kalshi trade prints THROUGH our price.
  --live   REAL ORDERS with real money.

Every decision is written to --log (JSONL) with the age of every input, the fair
value, the quote, Kalshi's book, and each order round trip in milliseconds.
"""

import argparse
import asyncio
import http.client
import json
import logging
import math
import os
import ssl
import urllib.parse
import statistics
import threading
import time
import uuid
from collections import deque
from types import SimpleNamespace

import websockets

from .brti import BRTIReplica
from .constituents import constituents
from .feeds import CF_EXTRA_CONNECTIONS, FEEDS
from .feeds_extra import EXTRA_VENUES
from .kalshi import WS_HOSTS, KalshiAuth, KalshiFeed, KalshiPerp, rest_get
from .kalshi_test import STEP, FastBRTI, fair_yes
from .vol import RealizedVol

REST_HOST = "external-api.kalshi.com"
API = "/trade-api/v2"
LEAD = [("kalshi_perp", "BTC-PERP"), ("binance", "BTCUSDT-PERP"), ("binance", "BTC/USDT"),
        ("bybit", "BTCUSDT-PERP"), ("bybit", "BTC/USDT"), ("coinbase", "BTC/USD"), ("okx", "BTCUSDT-PERP")]
TICK = 0.01
log = logging.getLogger("mm")


def now_s():
    return time.time()


# --------------------------------------------------------------------------
def phi(z):
    return 0.5 * (1 + math.erf(z / math.sqrt(2)))


class Sigma1s:
    """Live 1-second volatility in $: sigma_t^2 = 0.95 sigma_{t-1}^2 + 0.05 (P_t - P_{t-1})^2."""

    SEED = 20   # first estimate = mean square of the first 20 one-second changes

    def __init__(self):
        self.prev = None
        self.var = None
        self.seed = []

    def update(self, p):
        if self.prev is not None:
            d2 = (p - self.prev) ** 2
            if self.var is None:
                self.seed.append(d2)
                if len(self.seed) >= self.SEED:
                    self.var = sum(self.seed) / len(self.seed)
            else:
                self.var = 0.95 * self.var + 0.05 * d2
        self.prev = p

    @property
    def value(self):
        return math.sqrt(self.var) if self.var is not None else None


def fair_value(p_live, strike, close_ts, now, sigma, locked_ticks):
    """The user's model. Fair = Phi(Z).
    t_rem > 60 s:  Z = (P - K) / (sigma * sqrt(t_rem - 39.5))
    t_rem <= 60 s: m ticks locked (sum S_m), n = 60 - m left:
                   Z = (P - (60 K - S_m) / n) / (sigma * sqrt((n + 1)(2n + 1) / (6 n)))"""
    if p_live is None or strike is None or not sigma:
        return None
    t_rem = close_ts - now
    if t_rem > 60:
        return phi((p_live - strike) / (sigma * math.sqrt(t_rem - 39.5)))
    m = len(locked_ticks)
    n = 60 - m
    if n <= 0:
        return 1.0 if sum(locked_ticks) / 60 >= strike else 0.0
    target = (60 * strike - sum(locked_ticks)) / n
    return phi((p_live - target) / (sigma * math.sqrt((n + 1) * (2 * n + 1) / (6 * n))))


class Rest:
    """Signed Kalshi REST calls on a kept-alive HTTPS connection (one per thread)."""

    def __init__(self, auth):
        self.auth = auth
        self.local = threading.local()

    def _conn(self):
        c = getattr(self.local, "conn", None)
        if c is None:
            ctx = ssl.create_default_context()
            proxy = os.environ.get("HTTPS_PROXY") or os.environ.get("https_proxy")
            if proxy:   # go through the HTTPS proxy when the machine requires one
                u = urllib.parse.urlparse(proxy)
                c = http.client.HTTPSConnection(u.hostname, u.port, timeout=5, context=ctx)
                c.set_tunnel(REST_HOST, 443)
            else:
                c = http.client.HTTPSConnection(REST_HOST, timeout=5, context=ctx)
            self.local.conn = c
        return c

    def call(self, method, path, body=None, query=""):
        full = API + path
        headers = {**self.auth.headers(method, full), "User-Agent": "cf-orderbooks-mm",
                   "Content-Type": "application/json"}
        data = json.dumps(body) if body is not None else None
        for attempt in (0, 1):
            c = self._conn()
            try:
                t0 = time.perf_counter()
                c.request(method, full + query, body=data, headers=headers)
                r = c.getresponse()
                raw = r.read()
                ms = (time.perf_counter() - t0) * 1000
                try:
                    payload = json.loads(raw) if raw else {}
                except ValueError:
                    payload = {"raw": raw[:200].decode(errors="replace")}
                return r.status, payload, ms
            except (http.client.HTTPException, OSError):
                c.close()
                self.local.conn = None
                if attempt:
                    raise
        raise RuntimeError("unreachable")


# --------------------------------------------------------------------------
class Side:
    """Our one resting order on one side ("bid" = buy YES, "ask" = sell YES)."""

    def __init__(self, name):
        self.name = name
        self.coid = None
        self.order_id = None
        self.price = None
        self.count = 0.0        # resting remaining
        self.filled = 0.0       # filled on this order
        self.expires = 0
        self.busy = False       # a REST call for this side is in flight
        self.disabled_until = 0.0


class Trader:
    def __init__(self, args, rest, kfeed, rep, fast, rv, books, cf_keys, sigma=None):
        self.a = args
        self.sigma = sigma
        self.rest, self.kfeed, self.rep, self.fast, self.rv = rest, kfeed, rep, fast, rv
        self.books, self.cf_keys = books, cf_keys
        self.ctx = None         # MarketContext (1m/5m/15m candles, VWAP, books, flow, Kalshi L2)
        self.sides = {"bid": Side("bid"), "ask": Side("ask")}
        self.market = None
        self.pos = {}           # ticker -> net YES contracts
        self.cash = {}          # ticker -> cash flow from fills ($)
        self.settled = {}       # ticker -> final P&L ($)
        self.halted = None      # reason we stopped for good (kill switch)
        self.guard_fail = []
        self.last_loop = None
        self.kalshi_lat = deque(maxlen=200)
        self.private_ok = not args.live
        self.order_ms = deque(maxlen=500)
        self.decisions = 0
        self.logf = open(args.log, "a", buffering=1) if args.log else None
        self.fills = 0
        self.rest_errors = 0
        self.fair_hist = deque(maxlen=400)   # (ts, fair) every 50 ms, last 20 s
        self.exiting = False
        self.exit_retry = 0.0
        self.held = {}          # ticker -> (opened_ts, entry price)
        self.px_hist = deque(maxlen=600)    # (ts, our live BTC price) every 50 ms, last 30 s
        self.brti_hist = deque(maxlen=4000)  # (ts, our BRTI) every 50 ms, last 200 s
        self.venue_hist = {}    # (ts, mid) per exchange book - ALL of our exchanges
        self.sigma_hist = deque(maxlen=900)  # sigma1s once a second, last 15 min
        self.entering = False
        self.next_entry = 0.0
        self.scalp_dir = 0      # +1 rode a rise (long YES), -1 rode a fall (short YES)
        self.scalp_want = None  # (direction, until_ts): rest a maker entry while the move lasts
        self.scalp_peak = None  # best BRTI since entry (for the reversal exit)
        self.scalp_scratch = False  # move died: target lowered to the entry price
        self.last_signal = ""
        self.offsets = deque(maxlen=4)   # our replica's 60 s average minus Kalshi's strike
        self.offset = None
        if args.bias is not None:           # seed from an earlier calibration
            self.offsets.append(args.bias)
            self.offset = args.bias
        self.calibrating = set()

    # ---------------------------------------------------------------- logging
    def write(self, rec):
        if self.logf:
            self.logf.write(json.dumps(rec, default=str) + "\n")

    # ---------------------------------------------------------------- guards
    def guards(self, now, b):
        bad = []
        rep = self.rep
        if rep.ts is None or now - rep.ts > 0.5:
            bad.append("replica stale")
        elif len(rep.details.get("used", [])) < 5:
            bad.append(f"replica uses {len(rep.details.get('used', []))}/7 exchanges")
        fresh_cf = sum(1 for k in self.cf_keys if k in self.books and now - self.books[k].last_ts < 2)
        if fresh_cf < 5:
            bad.append(f"only {fresh_cf} CF books live")
        fresh_lead = sum(1 for k in LEAD if k in self.books and now - self.books[k].last_ts < 1)
        if fresh_lead < 3 or self.fast.value is None:
            bad.append(f"only {fresh_lead} lead books live")
        if not self.kfeed.connected:
            bad.append("kalshi feed down")
        if b is None:
            bad.append("no kalshi market")
        elif now - b.last_recv > 10:
            bad.append("kalshi book quiet > 10 s")
        if self.kalshi_lat and statistics.median(self.kalshi_lat) > 500:
            bad.append("kalshi data late")
        if self.last_loop is not None and now - self.last_loop > 0.1 + STEP:
            bad.append(f"loop late {now - self.last_loop - STEP:.2f}s")
        if not self.private_ok:
            bad.append("private order feed down")
        if self.rest_errors >= 5:
            self.halted = self.halted or f"{self.rest_errors} order calls failed to reach Kalshi"
        if self.a.model == "user" and not (self.sigma and self.sigma.value):
            bad.append("1-second volatility warming up")
        elif self.a.model == "old" and not (self.rv.rv(300, now) or self.rv.live()):
            bad.append("no volatility yet")
        if self.offset is None and not self.a.no_cal:
            bad.append("waiting for strike calibration at next market open")
        if b is not None and b.strike is None:
            bad.append("strike not known yet")
        return bad

    # ---------------------------------------------------------------- P&L
    def pnl(self, fair):
        total = sum(self.settled.values())
        for t, p in self.pos.items():
            if t in self.settled:
                continue
            b = self.market
            km = b.yes_mid() if (b and t == b.ticker) else None
            mark = km if km is not None else 0.5   # value open positions at Kalshi's mid
            total += self.cash.get(t, 0.0) + p * mark
        return total

    def on_fill(self, ticker, book_side, price, count, ts, source):
        sgn = 1 if book_side == "bid" else -1
        before = self.pos.get(ticker, 0.0)
        self.pos[ticker] = before + sgn * count
        # holding clock: starts when a position opens (or flips), cleared when flat
        if abs(self.pos[ticker]) < 1e-9:
            self.held.pop(ticker, None)
        elif abs(before) < 1e-9 or (before > 0) != (self.pos[ticker] > 0):
            self.held[ticker] = (now_s(), price)
            self.scalp_peak = None
            self.scalp_want = None
            self.scalp_scratch = False
        self.cash[ticker] = self.cash.get(ticker, 0.0) - sgn * price * count
        self.fills += 1
        self.write({"src": "fill", "mode": source, "ticker": ticker, "side": book_side,
                    "price": price, "count": count, "ts": ts, "pos": self.pos[ticker]})

    # ---------------------------------------------------------------- quoting
    @staticmethod
    def _best_ex(levels, own_price, own_size, best_first):
        """Best price on one side of Kalshi's book with our own resting size removed."""
        items = reversed(levels.items()) if best_first else levels.items()
        for p, q in items:
            if own_price is not None and abs(p - own_price) < 1e-9:
                q -= own_size
            if q > 1e-9:
                return p
        return None

    @staticmethod
    def taker_fee(price):
        """Kalshi quadratic taker fee for one contract, rounded up to the cent (makers pay 0)."""
        return math.ceil(0.07 * price * (1 - price) * 100 - 1e-9) / 100

    def book_info(self, b):
        """Kalshi's live book with our own orders removed: best bid/ask, sizes, depth, microprice."""
        sb, sa = self.sides["bid"], self.sides["ask"]
        own_no = None if sa.price is None else round(1 - sa.price, 4)

        def side(levels, own_p, own_q, n=3):
            out = []
            for p, q in reversed(levels.items()):
                if own_p is not None and abs(p - own_p) < 1e-9:
                    q -= own_q
                if q > 1e-9:
                    out.append((p, q))
                if len(out) >= n:
                    break
            return out
        bids = side(b.yes, sb.price, sb.count)
        nos = side(b.no, own_no, sa.count)
        asks = [(round(1 - p, 4), q) for p, q in nos]
        k_bid, bq = bids[0] if bids else (None, 0.0)
        k_ask, aq = asks[0] if asks else (None, 0.0)
        micro = None
        if k_bid is not None and k_ask is not None:
            micro = (k_bid * aq + k_ask * bq) / (aq + bq) if aq + bq > 0 else (k_bid + k_ask) / 2
        return {"k_bid": k_bid, "k_ask": k_ask, "bid_sz": bq, "ask_sz": aq, "micro": micro,
                "bid_depth": sum(q for _, q in bids), "ask_depth": sum(q for _, q in asks)}

    def target(self, now, b, fair):
        a = self.a
        if fair is None:
            return None, None, "no fair"
        tleft = b.close_ts - now
        inv = self.pos.get(b.ticker, 0.0)
        if tleft < a.taker_before and not (a.strategy == "scalp" and not a.scalp_allow_loss):
            return None, None, "taker exit window"
        if tleft < a.stop_before and abs(inv) < 1e-9:
            return None, None, f"last {a.stop_before:.0f}s"
        bk = self.book_info(b)
        k_bid, k_ask = bk["k_bid"], bk["k_ask"]
        self.last_book = bk
        if a.strategy == "scalp":
            # SCALP: no resting entry quotes. Holding -> one tight take-profit order only.
            hs = self.held.get(b.ticker)
            if abs(inv) < 1e-9 or not hs:
                w = self.scalp_want
                rb, ra = b.yes_bid(), b.yes_ask()     # raw book, our own order included
                if w and now < w[1] and rb is not None and ra is not None:
                    k_bid, k_ask = rb, ra
                    # MAKER ENTRY in the move's direction: join Kalshi's best bid (buy YES)
                    # or best ask (buy NO = sell YES)
                    if w[0] > 0:
                        return round(k_bid, 3), None, "scalp: maker entry (buy YES)"
                    return None, round(k_ask, 3), "scalp: maker entry (buy NO)"
                return None, None, "scalp: waiting for a clear move"
            entry = hs[1]
            # target: 2c at first, 1c once we've held for --scalp-tp-step seconds
            tp_d = self.scalp_target_c() / 100 if now - hs[0] < a.scalp_tp_step else 0.01
            if self.scalp_scratch:
                tp_d = 0.0      # move died: sell at what we paid - never lower
            nd = 3 if (entry < 0.10 or entry > 0.90) else 2     # deci-cent grid in the tails
            if inv > 0:
                tp = round(entry + tp_d, nd)
                if k_bid is not None and tp <= k_bid:     # market already pays it: hawk takes it
                    tp = round(k_bid + 10 ** -nd, nd)
                return None, min(tp, 0.999), "scalp: take-profit"
            tp = round(entry - tp_d, nd)
            if k_ask is not None and tp >= k_ask:
                tp = round(k_ask - 10 ** -nd, nd)
            return max(tp, 0.001), None, "scalp: take-profit"
        # ---- 1. MODEL UNCERTAINTY from volatility and time left: how much our fair value
        # moves if our price is off by u dollars (replica error + what BTC can move before we
        # can requote). Near the strike and near the close this is large -> quote wider.
        sig = self.sigma.value or 0.0
        u = math.sqrt(a.price_err ** 2 + sig ** 2 * a.horizon)
        f_up, f_dn = self.fair(b, now, shift=u), self.fair(b, now, shift=-u)
        unc = abs(f_up - f_dn) / 2 if f_up is not None and f_dn is not None else 0.0
        # ---- 2. FEES: makers pay none, but a position may have to be closed as a taker
        fee = a.fee_share * self.taker_fee(min(max(fair, 0.01), 0.99))
        # ---- 3. how jumpy fair has been (0.5 s changes over 10 s) and the trend
        jump, trend = 0.0, 0.0
        h = self.fair_hist
        if len(h) > 40:
            past = [f for t, f in h if now - t >= a.trend_secs]
            if past:
                trend = fair - past[-1]
            fs = [f for t, f in h if now - t <= 10][::10]
            if len(fs) > 4:
                jump = a.edge_vol * statistics.pstdev([y - x for x, y in zip(fs, fs[1:])])
        edge = max(a.edge, fee + unc + jump)
        # ---- THIN BOOK: few contracts near the top means few competitors -> don't sit far
        # away where we'd never trade. Shrink the edge with depth (never below the fee).
        depth = min(bk["bid_depth"], bk["ask_depth"])
        liq = max(a.thin_floor, min(1.0, depth / a.thin_depth)) if a.thin_depth > 0 else 1.0
        if liq < 1.0:
            edge = max(fee + TICK / 2, edge * liq)
        self.last_liq = liq
        self.last_edge, self.last_trend, self.last_unc, self.last_fee = edge, trend, unc, fee
        center = fair - a.skew * inv
        bid = math.floor((center - edge - a.momentum * max(-trend, 0.0)) / TICK + 1e-9) * TICK
        ask = math.ceil((center + edge + a.momentum * max(trend, 0.0)) / TICK - 1e-9) * TICK
        # ---- 4. LIQUIDITY: don't pay more than needed. If our limit is better than Kalshi's
        # best, sit one tick better than it (or join it when the spread is one tick).
        if k_bid is not None and k_ask is not None:
            room = k_ask - k_bid > TICK + 1e-9
            if bid > k_bid:
                bid = min(bid, k_bid + TICK if room else k_bid)
            if ask < k_ask:
                ask = max(ask, k_ask - TICK if room else k_ask)
        # thin book: keep an opening quote at most --max-behind ticks behind Kalshi's best,
        # as long as it still keeps the fee away from fair
        if liq < 1.0 and k_bid is not None and k_ask is not None:
            if bid < k_bid - a.max_behind * TICK and k_bid - a.max_behind * TICK <= fair - fee:
                bid = k_bid - a.max_behind * TICK
            if ask > k_ask + a.max_behind * TICK and k_ask + a.max_behind * TICK >= fair + fee:
                ask = k_ask + a.max_behind * TICK
        # ---- 5. EXITS: the closing side goes no worse than fair; it asks for more (up to
        # the uncertainty) when Kalshi's book leaves room for it
        fair_up = math.ceil((fair + a.exit_edge) / TICK - 1e-9) * TICK
        fair_dn = math.floor((fair - a.exit_edge) / TICK + 1e-9) * TICK
        if inv > 0:
            ask = fair_up
            if k_ask is not None and k_ask - TICK > ask:
                ask = min(k_ask - TICK, math.ceil((fair + unc) / TICK - 1e-9) * TICK)
        elif inv < 0:
            bid = fair_dn
            if k_bid is not None and k_bid + TICK < bid:
                bid = max(k_bid + TICK, math.floor((fair - unc) / TICK + 1e-9) * TICK)
        note = ""
        # NEVER HOLD LONG: after --hold-soft seconds the closing order jumps to the front of
        # Kalshi's book (one tick better than the best, or at the best when the spread is 1c)
        hs = self.held.get(b.ticker)
        if hs and abs(inv) > 1e-9 and now - hs[0] > a.hold_soft and k_bid is not None and k_ask is not None:
            note = "flattening"
            room = k_ask - k_bid > TICK + 1e-9
            if inv > 0:
                bid, ask = None, (k_ask - TICK if room else k_ask)
            else:
                ask, bid = None, (k_bid + TICK if room else k_bid)
        elif tleft < a.flatten_before:
            note = "flattening"
            if inv > 0 and k_ask is not None:
                bid, ask = None, (max(k_ask - TICK, (k_bid or 0) + TICK) if k_ask - (k_bid or 0) > TICK + 1e-9
                                  else k_ask)
            elif inv < 0 and k_bid is not None:
                ask, bid = None, (min(k_bid + TICK, (k_ask or 1) - TICK) if (k_ask or 1) - k_bid > TICK + 1e-9
                                  else k_bid)
            else:
                return None, None, "flat: no new positions near close"
        # ---- 6. ONE SIDE AT A TIME: holding -> only the closing side; flat -> only the side
        # our model favours against Kalshi's size-weighted (micro) price
        if a.one_side and note != "flattening":
            if inv > 1e-9:
                bid = None
            elif inv < -1e-9:
                ask = None
            elif bk["micro"] is not None:
                if fair >= bk["micro"]:
                    ask = None
                else:
                    bid = None
        # never cross Kalshi's book: stay post-only makers
        if bid is not None and k_ask is not None and bid >= k_ask:
            bid = k_ask - TICK
        if ask is not None and k_bid is not None and ask <= k_bid:
            ask = k_bid + TICK
        bid = round(bid, 2) if bid is not None else None
        ask = round(ask, 2) if ask is not None else None
        if bid is not None and (inv >= a.max_pos or not (0.10 if inv >= 0 else 0.01) <= bid <= (0.90 if inv >= 0 else 0.99)):
            bid = None
        if ask is not None and (inv <= -a.max_pos or not (0.10 if inv <= 0 else 0.01) <= ask <= (0.90 if inv <= 0 else 0.99)):
            ask = None
        return bid, ask, note

    # ---------------------------------------------------------------- momentum micro-scalps
    def _px_ago(self, now, secs):
        for t, p in reversed(self.px_hist):
            if now - t >= secs:
                return p
        return None

    def _fair_ago(self, now, secs):
        for t, f in reversed(self.fair_hist):
            if now - t >= secs:
                return f
        return None

    def _brti_ago(self, now, secs):
        for t, p in reversed(self.brti_hist):
            if now - t >= secs:
                return p
        return None

    def scalp_signal(self, now, b):
        """+1 = direction UP has built (scalp YES), -1 = DOWN has built (scalp NO), 0 = no.
        Direction built (all over the last --scalp-regime seconds):
          - BRTI moved at least --scalp-trend $ one way
          - and moved cleanly: net move / total path >= --scalp-er (a choppy window has
            lots of back-and-forth, so this ratio is low and we stay out)
          - the 60-RTI average (full 60 values) trended the same way, BRTI beyond it
          - most of ALL our exchange books moved the same way
          - still time left, Kalshi spread 1 cent
        While it holds, the bot keeps scalping 1-2 cents in that direction."""
        a = self.a
        tleft = b.close_ts - now
        sig, p_now = self.sigma.value, self.rep.value
        if sig is None or p_now is None:
            self.last_signal = "warming up"
            return 0
        if tleft < a.scalp_min_time:
            self.last_signal = f"last {a.scalp_min_time:.0f}s of the window: no entries"
            return 0
        sec = int(now)
        avg_now, n_now = self.rep.avg60(sec)
        avg_b, n_b = self.rep.avg60(sec - int(a.scalp_build))
        if n_now < 10 or n_b < 5:              # use whatever of the 60 we have after a restart
            self.last_signal = f"60-RTI average warming up ({n_now}/60)"
            return 0
        pts = [p for t, p in self.brti_hist if now - t <= a.scalp_regime][::int(20 * a.chop_step)]  # every --chop-step s
        if len(pts) < a.scalp_regime / a.chop_step * 0.8:
            self.last_signal = "collecting BRTI history"
            return 0
        path = sum(abs(y - x) for x, y in zip(pts, pts[1:])) or 1e-9
        er = abs(pts[-1] - pts[0]) / path
        # DIRECTION = price vs the strike as a whole: the trend of (BRTI - price to beat)
        # over the window so far (up to --trend-window s, at least 60 s): least-squares
        # slope x length, so one noisy second doesn't decide it
        tw = min(a.trend_window, max(60.0, now - (b.close_ts - 900)))   # never before the window opened
        dist = [p - (self.offset or 0.0) - b.strike
                for t, p in self.brti_hist if now - t <= tw][::20]
        if len(dist) < 30:
            self.last_signal = "collecting BRTI history"
            return 0
        n_ = len(dist)
        xm, ym = (n_ - 1) / 2, sum(dist) / n_
        sxx = sum((i - xm) ** 2 for i in range(n_)) or 1e-9
        slope = sum((i - xm) * (y - ym) for i, y in enumerate(dist)) / sxx
        net = slope * (n_ - 1)                     # fitted $ move over the history we have
        dist_now = dist[-1]
        span = n_ - 1                              # seconds of history actually used
        # DIRECTION (user): where price is vs the strike as a whole. Clearly below the
        # strike and not climbing back -> DOWN; clearly above and not falling back -> UP.
        # Near the strike, the trend decides.
        # DIRECTION = MOMENTUM (ride it): BRTI's move over the last --mom-secs seconds,
        # confirmed by the move over twice that. Not the side of the strike.
        p_m1, p_m2 = self._brti_ago(now, a.mom_secs), self._brti_ago(now, 2 * a.mom_secs)
        mom1 = (p_now - p_m1) if p_m1 is not None else 0.0
        mom2 = (p_now - p_m2) if p_m2 is not None else 0.0
        d = 1 if mom1 > 0 else -1
        momentum = abs(mom1) >= a.mom_min and mom2 * d > 0
        avg_trend = avg_now - avg_b
        lead = p_now - avg_now
        agree, seen = 0, 0
        for k, dq in self.venue_hist.items():
            if not dq or now - dq[-1][0] > 2:
                continue
            old = next((m for t, m in reversed(dq) if now - t >= a.mom_secs), None)
            if old is None:
                continue
            seen += 1
            if (dq[-1][1] - old) * d > 0:          # this exchange is moving our way too
                agree += 1
        base = statistics.median([v for _, v in self.sigma_hist]) if len(self.sigma_hist) >= 60 else sig
        self.last_vol_ratio = sig / base if base else 1.0
        k_bid, k_ask = b.yes_bid(), b.yes_ask()
        spread = (k_ask - k_bid) if k_bid is not None and k_ask is not None else None
        cd, cdesc = self.candle_setup(now)
        self.last_candle = (cd, cdesc)
        # CHOP (user's definition): up and down are fighting with no clear direction.
        #  (1) BRTI keeps crossing the price to beat: above the strike, then below, then
        #      above again (>= --chop-cross crossings in --chop-window s, $--chop-band deadband)
        #  (2) or it flips every second: up one second, down the next
        #      (>= --chop-flips direction flips among the last 10 one-second moves)
        # A clean move up or down, even a big one, is NOT chop.
        w_open = b.close_ts - 900                 # only this window (its own strike)
        rel = [p - (self.offset or 0.0) - b.strike
               for t, p in self.brti_hist if now - t <= a.chop_window and t >= w_open][::20]   # 1 s samples
        crosses, side = 0, 0
        for x in rel:
            s_ = 1 if x > a.chop_band else (-1 if x < -a.chop_band else 0)
            if s_ and side and s_ != side:
                crosses += 1
            if s_:
                side = s_
        secs = [p for t, p in self.brti_hist if now - t <= 11][::20]
        moves = [y - x for x, y in zip(secs, secs[1:]) if abs(y - x) > 0.25]
        flips = sum(1 for x, y in zip(moves, moves[1:]) if x * y < 0)
        # flip-flopping only counts as chop when there is no trend vs the strike overall
        # chop = up/down fighting AROUND THE STRIKE: strike crossings, or second-by-second
        # flip-flopping while price is still close to the strike. Far from the strike, a
        # sideways wiggle is not chop.
        # crossing the strike once or twice while trending through it is a move, not chop
        # chop = up/down fighting around the strike with NO momentum; real momentum is never chop
        chop_now = not momentum and (crosses >= a.chop_cross
                                     or (flips >= a.chop_flips and abs(dist_now) < a.scalp_trend))
        if chop_now:
            self.last_chop = now
        state = "CHOP" if chop_now else ("UP" if d > 0 else "DOWN")
        chop_recent = now - getattr(self, "last_chop", -1e9) < a.chop_wait
        self.last_signal = (f"{state}  strike crosses {crosses}/{a.chop_window:g}s (chop at {a.chop_cross})"
                            f"  1s flips {flips}/{len(moves)} (chop at {a.chop_flips})  candles: {cdesc}"
                            f"\n          MOMENTUM {mom1:+.2f}$/{a.mom_secs:g}s (need {a.mom_min:g}) {mom2:+.2f}$/{2 * a.mom_secs:g}s"
                            f"  vs strike {dist_now:+.2f}  trend {net:+.2f}$/{span:.0f}s"
                            f"  60-RTI avg {avg_now:,.2f} moved {avg_trend:+.2f}/{a.scalp_build:g}s"
                            f"  BRTI vs avg {lead:+.2f}  exchanges agree {agree}/{seen}"
                            f"  vol x{self.last_vol_ratio:.2f} -> target {self.scalp_target_c()}c"
                            f"  spread {spread * 100 if spread is not None else float('nan'):.1f}c")
        if spread is None or spread > 0.01 + 1e-9:
            return 0
        if chop_recent:
            self.last_signal = f"CHOP in the last {a.chop_wait:.0f}s - not trading  " + self.last_signal
            return 0
        # 60-RTI average must not be moving against the momentum
        if not momentum or avg_trend * d < -a.scalp_avg_trend or seen < 10 or agree < a.scalp_agree * seen:
            return 0
        ok, why = self.context_ok(d, p_now, b)
        # context is shown, not a gate: the user's rule is "direction is clear -> scalp it"
        self.last_signal += f"\n          context {'agrees' if ok else 'note: ' + why}"
        price = k_bid if d > 0 else k_ask
        return d if 0.05 <= price <= 0.95 else 0

    def candles(self, now):
        """BRTI candles of --candle-secs: list of (open, high, low, close, mid) for completed
        candles (oldest first) plus the one still forming."""
        cs = self.a.candle_secs
        cur = int(now // cs)
        buckets = {}
        for t, p in self.brti_hist:
            k = int(t // cs)
            if k > cur - self.a.candle_count - 2:
                buckets.setdefault(k, []).append(p)
        out = []
        for k in sorted(buckets):
            v = buckets[k]
            hi, lo = max(v), min(v)
            out.append((k, v[0], hi, lo, v[-1], (hi + lo) / 2))
        done = [c[1:] for c in out if c[0] < cur]
        forming = next((c[1:] for c in out if c[0] == cur), None)
        return done, forming

    def candle_setup(self, now):
        """+1 bullish continuation, -1 bearish, 0 none, and a short description.
        Bullish: the last --candle-count completed candles each made a higher high AND a
        higher low, each closed above its own midpoint (high+low)/2, and the price now is
        above the last candle's high (continuing). Bearish is the mirror image."""
        n = self.a.candle_count
        done, forming = self.candles(now)
        p = self.rep.value
        if len(done) < n + 1 or p is None:
            return 0, "building candles"
        c = done[-(n + 1):]       # n candles plus the one before them for the first comparison
        up = all(c[i][1] > c[i - 1][1] and c[i][2] > c[i - 1][2] and c[i][3] > c[i][4] for i in range(1, n + 1))
        dn = all(c[i][1] < c[i - 1][1] and c[i][2] < c[i - 1][2] and c[i][3] < c[i][4] for i in range(1, n + 1))
        last = c[-1]
        desc = "  ".join(f"[H{x[1] % 1000:.0f} L{x[2] % 1000:.0f} M{x[4] % 1000:.0f} C{x[3] % 1000:.0f}]" for x in c[1:])
        if up and p > last[1]:
            return 1, f"bull continuation {desc} now {p % 1000:.0f} > high"
        if dn and p < last[2]:
            return -1, f"bear continuation {desc} now {p % 1000:.0f} < low"
        state = "HH/HL" if up else ("LH/LL" if dn else "no structure")
        return 0, f"{state} {desc} now {p % 1000:.0f}"

    def context_ok(self, d, price, b):
        """The approved context rules (d = +1 bullish scalp, -1 bearish). Returns (ok, reason)."""
        s = getattr(self.ctx, "last", None) if self.ctx else None
        if not s or time.time() - s.get("_ts", 0) > 3:
            return False, "context not ready"
        m1, m5, m15, e, vt, fl, k = s["1m"], s["5m"], s["15m"], s["ema"], s["vt"], s["liq"], s["kalshi"]
        if not (m1["ok"] and m5["ok"] and m15["ok"] and e["ok"]):
            return False, "candle history not ready"
        atr = s["vol"]["atr_1m"] or 0.0
        # 1. 15m context: room to the next level (>= 1 ATR) or just broke through it; no fresh rejection
        if d > 0:
            if m15["to_res"] is not None and m15["to_res"] < atr and m15["breakout"] != "up":
                return False, f"15m resistance {m15['resistance']:,.0f} only {m15['to_res']:.0f} away"
            if any(x[0] == "resistance" for x in m15["rejection"]):
                return False, "15m rejection at resistance"
        else:
            if m15["to_sup"] is not None and m15["to_sup"] < atr and m15["breakout"] != "down":
                return False, f"15m support {m15['support']:,.0f} only {m15['to_sup']:.0f} away"
            if any(x[0] == "support" for x in m15["rejection"]):
                return False, "15m rejection at support"
        # 2. 5m / 1m must not be AGAINST the direction (a range is fine: the direction
        #    itself comes from BRTI vs the strike over the window)
        # (the 5m structure lags a move away from the strike by minutes, so it no longer
        #  blocks: direction comes from BRTI vs the strike; 5m is shown for context only)
        if m1["dir"] == -d:
            return False, "1m candle against us"
        # 3. 1m: no long opposing wick (rejection)
        if m1["long_opposing_wick"]:
            return False, "1m long opposing wick"
        # 4. averages: BRTI beyond VWAP and TWAP, EMA9 vs EMA21 our way
        if vt["vwap"] is None or (price - vt["vwap"]) * d <= 0:
            return False, "BRTI on the wrong side of VWAP"
        if vt["twap"] is None or (price - vt["twap"]) * d <= 0:
            return False, "BRTI on the wrong side of TWAP"
        if e["trend"] != d:
            return False, "EMA9/EMA21 against us"
        # 5. all exchanges: taker flow and book imbalance our way
        if s["flow"]["cvd_btc"] * d <= 0:
            return False, f"order flow against us (CVD {s['flow']['cvd_btc']:+.1f} BTC)"
        if fl["imbalance"].get(0.002, 0.0) * d <= 0:
            return False, f"exchange books lean against us ({fl['imbalance'].get(0.002, 0.0):+.2f})"
        # 6. Kalshi book not heavily against us
        if k["ok"] and k["imbalance"] * d < -0.5:
            return False, f"Kalshi book heavily against us ({k['imbalance']:+.2f})"
        return True, ""

    def scalp_target_c(self):
        """1 cent normally, 2 cents when volatility is high."""
        return 2 if getattr(self, "last_vol_ratio", 1.0) >= self.a.scalp_vol_hi else 1

    def scalp_stalled(self, now):
        """The move died or reversed: BRTI made no progress our way over --scalp-stall s."""
        p_now, p_s = self.rep.value, self._brti_ago(now, self.a.scalp_stall)
        if p_now is None or p_s is None or not self.scalp_dir:
            return False
        return (p_now - p_s) * self.scalp_dir <= 0

    async def taker_entry(self, b, direction, why):
        """Enter now: buy YES at Kalshi's ask (direction +1) or sell YES at its bid (-1)."""
        self.entering = True
        try:
            await self.cancel_all()
            side = "bid" if direction > 0 else "ask"
            price = b.yes_ask() if direction > 0 else b.yes_bid()
            if price is None:
                return
            self.scalp_dir = direction
            n = self.a.size
            if not self.a.live:
                self.on_fill(b.ticker, side, price, n, now_s(), "paper-taker")
                return
            st, p = await self._call(self.sides[side], "POST", "/portfolio/events/orders", {
                "ticker": b.ticker, "client_order_id": f"mms-{uuid.uuid4().hex[:20]}", "side": side,
                "count": f"{n:.2f}", "price": f"{price:.4f}", "time_in_force": "immediate_or_cancel",
                "self_trade_prevention_type": "maker"})
            print(f"SCALP IN ({why}) {b.ticker}: {'buy YES' if direction > 0 else 'buy NO (sell YES)'} "
                  f"{n:g} @ {price} -> status {st}, filled {p.get('fill_count')}", flush=True)
        finally:
            self.next_entry = now_s() + self.a.scalp_cooldown
            self.entering = False

    def check_stop(self, b, detected):
        """Fire the stop the moment Kalshi's price is --scalp-stop against our entry."""
        if self.exiting:          # (runs even after a halt: a held position stays protected)
            return
        hs, inv = self.held.get(b.ticker), self.pos.get(b.ticker, 0.0)
        if not hs or abs(inv) < 1e-9:
            return
        entry, stop = hs[1], self.a.scalp_stop
        kb, ka = b.yes_bid(), b.yes_ask()
        # TAKE PROFIT NOW: if Kalshi already pays our target (the market ran through it),
        # take it immediately instead of resting an order that can't sit there
        tp_d = 0.0 if self.scalp_scratch else (
            self.scalp_target_c() / 100 if now_s() - hs[0] < self.a.scalp_tp_step else 0.01)
        if inv > 0 and kb is not None and kb >= entry + tp_d - 1e-9 and kb > entry - 1e-9 and tp_d > 0 or \
                inv > 0 and kb is not None and self.scalp_scratch and kb >= entry - 1e-9:
            self.exiting = True
            asyncio.create_task(self.stop_exit(b, "ask", kb, abs(inv), entry, detected, "take profit"))
            return
        if inv < 0 and ka is not None and ka <= entry - tp_d + 1e-9 and tp_d > 0 or \
                inv < 0 and ka is not None and self.scalp_scratch and ka <= entry + 1e-9:
            self.exiting = True
            asyncio.create_task(self.stop_exit(b, "bid", ka, abs(inv), entry, detected, "take profit"))
            return
        if inv > 0 and kb is not None and kb <= entry - stop + 1e-9:
            self.exiting = True
            asyncio.create_task(self.stop_exit(b, "ask", kb, abs(inv), entry, detected))
        elif inv < 0 and ka is not None and ka >= entry + stop - 1e-9:
            self.exiting = True
            asyncio.create_task(self.stop_exit(b, "bid", ka, abs(inv), entry, detected))

    async def stop_exit(self, b, side, price, n, entry, detected, why="3c stop"):
        """Sell NOW: cancel the take-profit and send the immediate-or-cancel sell at the same
        time (one round trip, not two). The sell may go --stop-slip below Kalshi's price so
        it still fills if the book drops further in the next milliseconds."""
        try:
            slip = 0.0 if why == "take profit" else self.a.stop_slip
            limit = max(price - slip, 0.001) if side == "ask" else min(price + slip, 0.999)
            tp = self.sides["ask" if side == "ask" else "bid"]
            body = {"ticker": b.ticker, "client_order_id": f"mmstop-{uuid.uuid4().hex[:18]}", "side": side,
                    "count": f"{n:.2f}", "price": f"{limit:.4f}", "time_in_force": "immediate_or_cancel",
                    "reduce_only": True, "self_trade_prevention_type": "maker"}
            sent = now_s()
            jobs = [self._call(tp, "POST", "/portfolio/events/orders", body)]
            if tp.order_id and not tp.busy:
                jobs.append(self.cancel(tp, b.ticker))
            res = await asyncio.gather(*jobs, return_exceptions=True)
            st, p = res[0] if isinstance(res[0], tuple) else (0, {})
            print(f"EXIT ({why}) {b.ticker}: entry {entry:.3f}, Kalshi {price:.3f} -> {side} {n:g} limit {limit:.3f}"
                  f" | detected->sent {1000 * (sent - detected):.0f} ms, round trip {1000 * (now_s() - sent):.0f} ms"
                  f" | status {st}, filled {p.get('fill_count')}", flush=True)
        finally:
            self.exit_retry = now_s() + 0.2
            self.exiting = False

    def exit_not_lower(self, b):
        """Kalshi's price would close the position at or above what we paid."""
        hs, inv = self.held.get(b.ticker), self.pos.get(b.ticker, 0.0)
        if not hs:
            return False
        stop = self.a.scalp_stop
        if inv > 0:
            p = b.yes_bid()
            return p is not None and p >= hs[1] - stop
        p = b.yes_ask()
        return p is not None and p <= hs[1] + stop

    def hold_breach(self, now, b, fair):
        """Reason to close right now at Kalshi's price: held too long, or fair moved against us."""
        opened, entry = self.held[b.ticker]
        inv = self.pos.get(b.ticker, 0.0)
        if self.a.strategy == "scalp":      # only the user's exits: move reversed, or window ending
            p_now, sig = self.rep.value, self.sigma.value
            if p_now is not None and sig:
                d = self.scalp_dir or (1 if inv > 0 else -1)
                if self.scalp_peak is None or (p_now - self.scalp_peak) * d > 0:
                    self.scalp_peak = p_now
                give_back = (self.scalp_peak - p_now) * d
                need = self.a.scalp_rev_k * sig * math.sqrt(self.a.scalp_window)
                if give_back >= need:
                    return f"move reversed (BRTI gave back ${give_back:.2f})"   # out NOW, profit or loss
            self.scalp_signal(now, b)           # keep reading the market while we hold
            # 1m exits: forming candle shows a long opposing wick, momentum slowing, or the
            # last 1m structure broke (price back through the last 1m candle's midpoint)
            cs = getattr(self.ctx, "last", None) if self.ctx else None
            dd = self.scalp_dir or (1 if inv > 0 else -1)
            grace = now - opened >= self.a.scalp_grace
            if grace and cs and cs["1m"]["ok"] and p_now is not None:
                why = None
                fc = cs["1m"].get("forming")
                if fc and fc["h"] > fc["l"]:
                    rng = fc["h"] - fc["l"]
                    opp = (fc["h"] - max(fc["o"], fc["c"])) / rng if dd > 0 else (min(fc["o"], fc["c"]) - fc["l"]) / rng
                    if opp >= 0.4 and rng >= 0.5 * (cs["vol"]["atr_1m"] or 0):
                        why = f"long opposing wick on the 1m candle ({opp:.0%})"
                # (1m "slowing" / midpoint are minute-scale signals - too slow for a
                #  seconds-long scalp, they only cut winners; momentum exits use BRTI itself)
                if why:
                    return why                          # out NOW, profit or loss
            # 3c STOP: Kalshi's price is 3 cents (or more) against our entry -> sell now
            kb, ka = b.yes_bid(), b.yes_ask()
            if inv > 0 and kb is not None and kb <= entry - self.a.scalp_stop + 1e-9:
                return f"3c stop: bid {kb:.2f} vs entry {entry:.2f}"
            if inv < 0 and ka is not None and ka >= entry + self.a.scalp_stop - 1e-9:
                return f"3c stop: ask {ka:.2f} vs entry {entry:.2f}"
            if grace and self.last_signal.startswith("CHOP"):
                return "window turned choppy"
            # ORDER FLOW turned against us: Kalshi's top-of-book queue now leans hard the other
            # way (the side we need to exit into is thinning / the other side is stacking)
            if grace:
                bk = self.book_info(b)
                bq, aq = bk["bid_sz"], bk["ask_sz"]
                if bq + aq > 0:
                    imb = (bq - aq) / (bq + aq)        # +1 all bids, -1 all asks
                    if imb * dd <= -self.a.scalp_flow_exit:
                        return f"Kalshi queue turned against us (imbalance {imb:+.2f})"
            if self.a.scalp_max_hold > 0 and now - opened > self.a.scalp_max_hold:
                return f"held {now - opened:.0f}s"
            if b.close_ts - now < self.a.taker_before:
                return "window ending"
            return None
        if now - opened > self.a.hold_max:
            return f"held {now - opened:.0f}s > {self.a.hold_max:.0f}s"
        if fair is not None and (inv > 0 and fair < entry - self.a.stop_loss
                                 or inv < 0 and fair > entry + self.a.stop_loss):
            return f"fair {fair:.3f} moved against entry {entry:.3f}"
        return None

    def take_exit(self, now, b, fair):
        """Close a position against Kalshi's book when its price beats our fair value by more
        than the taker fee + a margin (uses the liquidity that is there)."""
        a = self.a
        inv = self.pos.get(b.ticker, 0.0)
        if abs(inv) < 1e-9 or fair is None or self.exiting or now < self.exit_retry:
            return None
        bk = getattr(self, "last_book", None) or self.book_info(b)
        if inv > 0 and bk["k_bid"] is not None:
            p = bk["k_bid"]
            if p - self.taker_fee(p) >= fair + a.take_edge:
                return p
        if inv < 0 and bk["k_ask"] is not None:
            p = bk["k_ask"]
            if p + self.taker_fee(p) <= fair - a.take_edge:
                return p
        return None

    # ---------------------------------------------------------------- orders
    async def _call(self, side, method, path, body=None, query=""):
        t0 = now_s()
        try:
            st, payload, ms = await asyncio.to_thread(self.rest.call, method, path, body, query)
        except Exception as e:  # noqa: BLE001 - network failure: treat as a failed call
            self.rest_errors += 1
            self.write({"src": "rest", "side": side.name, "method": method, "path": path,
                        "status": 0, "error": repr(e)[:200], "sent": t0})
            return 0, {}
        self.order_ms.append(ms)
        self.write({"src": "rest", "side": side.name, "method": method, "path": path, "status": st,
                    "ms": round(ms, 1), "sent": t0, "resp": payload})
        return st, payload

    async def place(self, side, ticker, price, count):
        side.busy = True
        try:
            coid = f"mm-{uuid.uuid4().hex[:20]}"
            exp = int(now_s() + self.a.ttl)
            if not self.a.live:
                side.coid, side.order_id, side.price, side.count, side.filled, side.expires = \
                    coid, coid, price, count, 0.0, exp
                self.write({"src": "paper_order", "action": "create", "side": side.name, "price": price,
                            "count": count, "ticker": ticker})
                return
            st, p = await self._call(side, "POST", "/portfolio/events/orders", {
                "ticker": ticker, "client_order_id": coid, "side": side.name, "count": f"{count:.2f}",
                "price": f"{price:.4f}", "time_in_force": "good_till_canceled", "expiration_time": exp,
                "post_only": True, "self_trade_prevention_type": "maker", "cancel_order_on_pause": True})
            if st == 201:
                side.coid, side.order_id, side.price, side.expires = coid, p.get("order_id"), price, exp
                side.count, side.filled = float(p.get("remaining_count", count)), 0.0
                fc = float(p.get("fill_count", 0) or 0)
                if fc:
                    self.on_fill(ticker, side.name, price, fc, now_s(), "live")
            else:
                side.disabled_until = now_s() + 2   # e.g. post-only would cross, balance
        finally:
            side.busy = False

    async def amend(self, side, ticker, price):
        side.busy = True
        try:
            exp = int(now_s() + self.a.ttl)
            if not self.a.live:
                side.price, side.expires = price, exp
                self.write({"src": "paper_order", "action": "amend", "side": side.name, "price": price})
                return
            new_coid = f"mm-{uuid.uuid4().hex[:20]}"
            body = {"ticker": ticker, "side": side.name, "count": f"{side.filled + side.count:.2f}",
                    "client_order_id": side.coid, "updated_client_order_id": new_coid,
                    "expiration_time": exp}
            if price is not None and price != side.price:
                body["price"] = f"{price:.4f}"
            st, p = await self._call(side, "POST", f"/portfolio/events/orders/{side.order_id}/amend", body)
            if st in (200, 201):
                o = p.get("order", p)
                side.coid = new_coid
                side.order_id = o.get("order_id", side.order_id)
                side.price = price if price is not None else side.price
                side.expires = exp
            else:
                await self._cancel_now(side, ticker)
        finally:
            side.busy = False

    async def _cancel_now(self, side, ticker):
        if self.a.live and side.order_id:
            await self._call(side, "DELETE", f"/portfolio/events/orders/{side.order_id}",
                             query=f"?market_ticker={ticker}")
        elif side.order_id:
            self.write({"src": "paper_order", "action": "cancel", "side": side.name})
        side.coid = side.order_id = side.price = None
        side.count = side.filled = 0.0

    async def cancel(self, side, ticker):
        if side.order_id is None:
            return
        side.busy = True
        try:
            await self._cancel_now(side, ticker)
        finally:
            side.busy = False

    async def cancel_all(self):
        t = self.market.ticker if self.market else None
        await asyncio.gather(*(self.cancel(s, t) for s in self.sides.values() if not s.busy))

    def sync(self, now, b, want):
        """Start REST work (without waiting) to make each side match the quote."""
        a = self.a
        for name, price in want.items():
            s = self.sides[name]
            if s.busy or now < s.disabled_until:
                continue
            if price is None:
                if s.order_id:
                    asyncio.create_task(self.cancel(s, b.ticker))
            elif s.order_id is None:
                asyncio.create_task(self.place(s, b.ticker, price, a.size))
            elif s.count <= 1e-9:
                s.coid = s.order_id = s.price = None
                s.count = s.filled = 0.0
            elif abs(price - s.price) > 1e-9 or s.expires - now < a.ttl / 2:
                asyncio.create_task(self.amend(s, b.ticker, price))

    async def taker_exit(self, b, why="close"):
        """Close the whole position now with an immediate-or-cancel order at Kalshi's best price."""
        self.exiting = True
        try:
            await self.cancel_all()
            pos = self.pos.get(b.ticker, 0.0)
            if abs(pos) < 1e-9:
                return
            side = "ask" if pos > 0 else "bid"          # sell YES we hold / buy back YES we sold
            price = b.yes_bid() if pos > 0 else b.yes_ask()
            if price is None:
                return
            n = abs(pos)
            if not self.a.live:
                self.on_fill(b.ticker, side, price, n, now_s(), "paper-taker")
                return
            st, p = await self._call(self.sides[side], "POST", "/portfolio/events/orders", {
                "ticker": b.ticker, "client_order_id": f"mmx-{uuid.uuid4().hex[:20]}", "side": side,
                "count": f"{n:.2f}", "price": f"{price:.4f}", "time_in_force": "immediate_or_cancel",
                "reduce_only": True, "self_trade_prevention_type": "maker"})
            print(f"EXIT ({why}) {b.ticker}: {side} {n:g} @ {price} -> status {st}, filled {p.get('fill_count')}", flush=True)
            # fills arrive on the private feed; if nothing filled, try again shortly
        finally:
            self.exit_retry = now_s() + 0.3
            self.exiting = False

    # ---------------------------------------------------------------- paper fills
    def paper_trade(self, b, msg):
        """Simulated fill: only when a Kalshi trade prints strictly THROUGH our price."""
        if self.a.live or b is not self.market:
            return
        p = float(msg.get("yes_price_dollars") or 0)
        n = float(msg.get("count_fp") or 0)
        for s in self.sides.values():
            if s.order_id is None or s.count <= 0:
                continue
            if (s.name == "bid" and p < s.price - 1e-9) or (s.name == "ask" and p > s.price + 1e-9):
                q = min(n, s.count)
                s.count -= q
                s.filled += q
                self.on_fill(b.ticker, s.name, s.price, q, now_s(), "paper")
                if s.count <= 1e-9:
                    s.coid = s.order_id = s.price = None
                    s.count = s.filled = 0.0

    # ---------------------------------------------------------------- main loop
    async def run(self):
        a = self.a
        while True:
            await asyncio.sleep(STEP - time.time() % STEP)
            now = now_s()
            b = self.kfeed.current
            if self.rep.value is not None:
                self.fast.update(self.rep.value, now)
            if self.fast.value:
                self.px_hist.append((now, self.fast.value))
            if self.rep.value is not None:
                self.brti_hist.append((now, self.rep.value))
            for k, bk_ in list(self.books.items()):
                if bk_ is not None and now - bk_.last_ts < 2:
                    bb, ba = bk_.best_bid(), bk_.best_ask()
                    if bb is not None and ba is not None and bb < ba:
                        self.venue_hist.setdefault(k, deque(maxlen=2400)).append((now, (bb + ba) / 2))
            if self.sigma.value and (not self.sigma_hist or now - self.sigma_hist[-1][0] >= 1):
                self.sigma_hist.append((now, self.sigma.value))
            if b is not self.market:
                self.fair_hist.clear()
                if self.market is not None:
                    await self.cancel_all()
                    asyncio.create_task(self.settle_later(self.market))
                self.market = b
            bad = self.guards(now, b)
            self.last_loop = now
            fair = None
            if b is not None and b.ticker not in self.calibrating:
                self.calibrating.add(b.ticker)
                asyncio.create_task(self.calibrate(b))
            if not bad:
                fair = self.fair(b, now)
                if fair is not None:
                    if self.fair_hist and self.fair_hist[-1][0] < now - 1:   # gap: start over
                        self.fair_hist.clear()
                    self.fair_hist.append((now, fair))
            pnl = self.pnl(fair)
            if pnl < -a.max_loss and not self.halted:
                self.halted = f"loss limit: P&L ${pnl:.2f} < -${a.max_loss:.2f}"
            if self.halted:
                bad = [self.halted]
            if bad:
                if any(s.order_id for s in self.sides.values()):
                    await self.cancel_all()
                self.guard_fail = bad
                want, note = {"bid": None, "ask": None}, "; ".join(bad)
            else:
                self.guard_fail = []
                bid, ask, note = self.target(now, b, fair)
                want = {"bid": bid, "ask": ask}
                self.sync(now, b, want)
            # FINAL EXIT: in the last --taker-before seconds close any position at Kalshi's
            # price (pays the taker fee) instead of holding it to resolution. Needs only
            # Kalshi's live book, so it runs even when one of our feeds is stale.
            if b is not None and b.close_ts - now < a.taker_before and b.close_ts > now + 1 \
                    and abs(self.pos.get(b.ticker, 0.0)) > 1e-9 and now - b.last_recv < 3 \
                    and not self.exiting and now >= self.exit_retry \
                    :
                asyncio.create_task(self.taker_exit(b, "close"))
            elif b is not None and abs(self.pos.get(b.ticker, 0.0)) > 1e-9 and b.ticker in self.held \
                    and now - b.last_recv < 3 and not self.exiting and now >= self.exit_retry \
                    and (why_out := self.hold_breach(now, b, fair)):
                asyncio.create_task(self.taker_exit(b, why_out))
            elif a.strategy == "scalp" and b is not None and not self.guard_fail \
                    and abs(self.pos.get(b.ticker, 0.0)) < 1e-9 and not self.entering and not self.exiting \
                    and now >= self.next_entry and now >= self.exit_retry:
                d = self.scalp_signal(now, b)
                if d:
                    if not self.scalp_want or self.scalp_want[0] != d:
                        print(f"SCALP SIGNAL {'UP -> resting buy YES at bid' if d > 0 else 'DOWN -> resting buy NO at ask'}"
                              f" ({self.last_signal})", flush=True)
                    self.scalp_want = (d, now + a.scalp_entry_ttl)
                    self.scalp_dir = d
                elif self.scalp_want and now >= self.scalp_want[1]:
                    self.scalp_want = None
            elif b is not None and not self.guard_fail and a.take_exits and a.strategy != "scalp" \
                    and self.take_exit(now, b, fair) is not None:
                asyncio.create_task(self.taker_exit(b, "kalshi pays above fair"))
            self.decisions += 1
            if self.decisions % 2 == 0 or bad:   # log at 10 Hz
                lead_ages = [now - self.books[k].last_ts for k in LEAD if k in self.books]
                self.write({
                    "src": "decision", "ts": now, "market": b.ticker if b else None,
                    "strike": b.strike if b else None, "secs_left": round(b.close_ts - now, 1) if b else None,
                    "brti": self.rep.value, "brti_age_ms": round((now - self.rep.ts) * 1000) if self.rep.ts else None,
                    "fast": self.fast.value, "lead_age_ms": round(min(lead_ages) * 1000) if lead_ages else None,
                    "kalshi_age_ms": round((now - b.last_recv) * 1000) if b else None,
                    "kalshi_lat_ms": round(statistics.median(self.kalshi_lat)) if self.kalshi_lat else None,
                    "fair": fair, "k_bid": b.yes_bid() if b else None, "k_ask": b.yes_ask() if b else None,
                    "want": want, "resting": {n: (s.price, s.count) for n, s in self.sides.items()},
                    "pos": self.pos.get(b.ticker, 0.0) if b else 0.0, "pnl": round(pnl, 4), "note": note,
                    "sigma1s": self.sigma.value if self.sigma else None, "edge": round(getattr(self, "last_edge", 0), 4), "trend": round(getattr(self, "last_trend", 0), 4)})
            if self.halted and not any(s.order_id or s.busy for s in self.sides.values()):
                return

    def fair(self, b, now, shift=0.0):
        if b is None or b.strike is None:
            return None
        off = (self.offset or 0.0) - shift
        if self.a.model == "user":
            close = int(b.close_ts)
            locked = [self.rep.per_second[s] - off for s in range(close - 59, min(int(now), close) + 1)
                      if s in self.rep.per_second] if now > close - 60 else []
            p_live = self.fast.value - off if self.fast.value is not None else None
            return fair_value(p_live, b.strike, b.close_ts, now, self.sigma.value, locked)
        eff = SimpleNamespace(strike=b.strike + off, close_ts=b.close_ts)
        return fair_yes(self.rep, self.rv, eff, now, spot=self.fast.value)

    async def calibrate(self, b):
        """Fetch the strike once the market opens; measure our replica's bias against it."""
        open_ts = int(b.close_ts - 900)
        for _ in range(600):
            if now_s() >= open_ts + 1:
                if b.strike is None:
                    try:
                        m = (await asyncio.to_thread(rest_get, f"/markets/{b.ticker}"))["market"]
                        if m.get("floor_strike") is not None:
                            b.strike = float(m["floor_strike"])
                    except Exception:  # noqa: BLE001
                        pass
                if b.strike is not None:
                    ours, n = self.rep.avg60(open_ts)
                    if n >= 55:
                        self.offsets.append(ours - b.strike)
                        self.offset = statistics.median(self.offsets)
                    self.write({"src": "calibration", "ticker": b.ticker, "strike": b.strike,
                                "our_avg60": ours, "n": n, "offset": self.offset})
                    print(f"calibration {b.ticker}: strike {b.strike:,.2f}, our 60s avg "
                          f"{ours if ours is None else round(ours, 2)} (n={n}) -> bias {self.offset}", flush=True)
                    return
            await asyncio.sleep(1)

    async def settle_later(self, b):
        """After a market closes, book its final P&L from Kalshi's result."""
        from .kalshi import rest_get
        pos = self.pos.get(b.ticker, 0.0)
        for _ in range(60):
            await asyncio.sleep(10)
            try:
                m = (await asyncio.to_thread(rest_get, f"/markets/{b.ticker}"))["market"]
            except Exception:  # noqa: BLE001
                continue
            if m.get("result") in ("yes", "no"):
                payout = pos * (1.0 if m["result"] == "yes" else 0.0)
                self.settled[b.ticker] = self.cash.get(b.ticker, 0.0) + payout
                self.write({"src": "settle", "ticker": b.ticker, "result": m["result"],
                            "expiration_value": m.get("expiration_value"), "pos": pos,
                            "pnl": self.settled[b.ticker]})
                return

    # ---------------------------------------------------------------- Kalshi events
    def on_kalshi(self, kind, feed, m, recv):
        msg = m.get("msg", {})
        ts = msg.get("ts_ms")
        if ts:
            self.kalshi_lat.append(recv * 1000 - ts)
        if kind == "trade":
            b = feed.books.get(msg.get("market_ticker"))
            if b is not None:
                self.paper_trade(b, msg)
        # WATCH LIKE A HAWK: on every Kalshi book change (not the 50 ms loop) check the stop
        if self.a.strategy == "scalp" and kind in ("orderbook_delta", "orderbook_snapshot", "trade"):
            b = self.market
            if b is not None and msg.get("market_ticker") == b.ticker:
                self.check_stop(b, recv)

    async def private_feed(self, auth):
        """Our fills, orders and positions (live mode)."""
        url = WS_HOSTS["dedicated"]
        while True:
            try:
                async with websockets.connect(url, additional_headers=auth.headers(), ping_interval=None,
                                              max_size=None, open_timeout=15, close_timeout=1) as ws:
                    await ws.send(json.dumps({"id": 1, "cmd": "subscribe",
                                              "params": {"channels": ["fill", "user_orders"]}}))
                    self.private_ok = True
                    async for raw in ws:
                        self.on_private(json.loads(raw))
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001
                log.warning("private feed: %r", e)
            self.private_ok = False
            await asyncio.sleep(1)

    def on_private(self, m):
        t, d = m.get("type"), m.get("msg", {})
        if t == "fill":
            side = d.get("book_side")
            self.on_fill(d.get("market_ticker"), side, float(d["yes_price_dollars"]),
                         float(d["count_fp"]), d.get("ts_ms", 0) / 1000, "live")
            for s in self.sides.values():
                if s.order_id == d.get("order_id"):
                    q = float(d["count_fp"])
                    s.count = max(s.count - q, 0.0)
                    s.filled += q
        elif t == "user_order":
            for s in self.sides.values():
                if d.get("client_order_id") == s.coid or d.get("order_id") == s.order_id:
                    if d.get("status") in ("canceled", "executed") and not s.busy:
                        s.coid = s.order_id = s.price = None
                        s.count = s.filled = 0.0
                    else:
                        s.count = float(d.get("remaining_count_fp", s.count))
        self.write({"src": "private", "type": t, "msg": d})


# --------------------------------------------------------------------------
async def status(tr, t0):
    while True:
        await asyncio.sleep(1)
        try:
            _status_line(tr)
        except Exception as e:  # noqa: BLE001
            print("status error:", repr(e), flush=True)


def _status_line(tr):
    if True:
        b, now = tr.market or tr.kfeed.current, now_s()
        fair = tr.fair(b, now) if b and not tr.guard_fail else None
        # the model's pieces: distance to strike, vol over the time left, probability
        off = tr.offset or 0.0
        sig = tr.sigma.value if tr.sigma else None
        if b and b.strike is not None and tr.fast.value is not None and sig:
            t_rem = b.close_ts - now
            dist = tr.fast.value - off - b.strike
            if t_rem > 60:
                sd = sig * math.sqrt(max(t_rem - 39.5, 1e-9))
            else:
                n = max(60 - sum(1 for s_ in range(int(b.close_ts) - 59, min(int(now), int(b.close_ts)) + 1)
                                 if s_ in tr.rep.per_second), 1)
                sd = sig * math.sqrt((n + 1) * (2 * n + 1) / (6 * n))
            print(f"   MODEL  price {tr.fast.value - off:,.2f}  strike {b.strike:,.2f}  distance {dist:+.2f}  "
                  f"sigma1s ${sig:.2f}  sd to close ${sd:.2f}  Z {dist / sd:+.2f}  "
                  f"P(YES) {fair * 100 if fair is not None else float('nan'):.1f}%", flush=True)
        if tr.a.strategy == "scalp" and tr.last_signal:
            print(f"   SCALP  {tr.last_signal}", flush=True)
        bk = getattr(tr, "last_book", None)
        if bk and bk["k_bid"] is not None and bk["k_ask"] is not None:
            print(f"   QUOTE  edge {getattr(tr, 'last_edge', 0) * 100:.1f}c = fee {getattr(tr, 'last_fee', 0) * 100:.1f}c"
                  f" + vol/time {getattr(tr, 'last_unc', 0) * 100:.1f}c (+jumps; min {tr.a.edge * 100:.0f}c)"
                  f" liquidity x{getattr(tr, 'last_liq', 1):.2f}"
                  f"   kalshi {bk['k_bid']:.3f} x{bk['bid_sz']:.0f} / {bk['k_ask']:.3f} x{bk['ask_sz']:.0f}"
                  f"  depth3 {bk['bid_depth']:.0f}/{bk['ask_depth']:.0f}  micro {bk['micro']:.3f}", flush=True)
        ms = statistics.median(tr.order_ms) if tr.order_ms else None
        s = tr.sides
        print(f"{time.strftime('%H:%M:%S', time.gmtime())} {'LIVE' if tr.a.live else 'PAPER'} "
              f"{b.ticker if b else '-'} left {(b.close_ts - now) if b else 0:5.0f}s  BRTI {tr.rep.value or 0:,.2f} "
              f"fast {tr.fast.value or 0:,.2f}  fair {fair if fair is None else round(fair, 3)}  "
              f"kalshi {b.yes_bid() if b else None}/{b.yes_ask() if b else None}  "
              f"ours {s['bid'].price}/{s['ask'].price}  pos {tr.pos.get(b.ticker, 0) if b else 0:+.0f}  "
              f"P&L ${tr.pnl(fair):+.2f}  fills {tr.fills}  order rtt {ms and round(ms)}ms  "
              f"{'HALT: ' + '; '.join(tr.guard_fail) if tr.guard_fail else 'OK'}", flush=True)


async def amain(args):
    auth = KalshiAuth()
    rest = Rest(auth)
    books, cons = {}, constituents()
    cf = [FEEDS[ex](cons[ex], books) for ex in cons]
    feeds = list(cf) + [cls(cons[ex], books) for ex in cons for cls in CF_EXTRA_CONNECTIONS.get(ex, [])]
    feeds += [cls(None, books) for classes in EXTRA_VENUES.values() for cls in classes
              if cls.name != "hyperliquid"]
    feeds.append(KalshiPerp(None, books, auth))
    cf_map = {(f.name, p): f for f in cf for p in f.pairs.values()}
    rep = BRTIReplica(books, list(cons), cf_map)
    rv = RealizedVol()
    fast = FastBRTI(books, LEAD)
    tr = None
    kfeed = KalshiFeed(auth, "shared", lambda *e: tr and tr.on_kalshi(*e))
    sigma = Sigma1s()
    tr = Trader(args, rest, kfeed, rep, fast, rv, books, [(ex, "BTC/USD") for ex in cons], sigma)
    from .context import MarketContext
    ctx = MarketContext(books, rep, sigma)
    tr.ctx = ctx
    await asyncio.to_thread(ctx.seed_history)

    async def vol_sampler():
        last = None
        while True:
            await asyncio.sleep(1 - time.time() % 1)
            if rep.value is not None and int(time.time()) != last:
                last = int(time.time())
                rv.add(time.time(), rep.value)
                sigma.update(rep.value)
                b_ = kfeed.current
                try:
                    ctx.tick(time.time(), rep.value, (b_.close_ts - 900) if b_ else None)
                    snap = ctx.snapshot(time.time(), rep.value, b_)
                    snap["_ts"] = time.time()
                    ctx.last = snap
                except Exception as e:  # noqa: BLE001
                    print("context error:", repr(e), flush=True)

    tasks = [asyncio.create_task(f.run()) for f in feeds]
    tasks += [asyncio.create_task(rep.run()), asyncio.create_task(kfeed.run()),
              asyncio.create_task(vol_sampler())]
    if args.live:
        tasks.append(asyncio.create_task(tr.private_feed(auth)))
    tasks.append(asyncio.create_task(status(tr, now_s())))
    print(f"{'LIVE - REAL ORDERS' if args.live else 'PAPER - no orders sent'}: size {args.size}, "
          f"max position {args.max_pos}, edge {args.edge}, skew {args.skew}, loss limit ${args.max_loss}, "
          f"stop {args.stop_before}s before close, order ttl {args.ttl}s. Warming up "
          f"{args.warmup}s (feeds + volatility)...", flush=True)
    # pick up positions we already hold (e.g. after a restart)
    st, p, _ = await asyncio.to_thread(rest.call, "GET", "/portfolio/positions", None, "?limit=200")
    for mp in p.get("market_positions", []) if st == 200 else []:
        q = float(mp.get("position_fp") or 0)
        if q and mp.get("ticker", "").startswith("KXBTC15M"):
            tr.pos[mp["ticker"]] = q
            tr.cash[mp["ticker"]] = -float(mp.get("market_exposure_dollars") or 0) * (1 if q > 0 else -1)
            entry = abs(float(mp.get("market_exposure_dollars") or 0)) / abs(q)
            tr.held[mp["ticker"]] = (now_s(), entry if q > 0 else 1 - entry)
            print(f"existing position {mp['ticker']}: {q:+.2f}", flush=True)
    await asyncio.sleep(args.warmup)
    main = asyncio.create_task(tr.run())
    # Ctrl-C / kill: stop the trading loop cleanly so every order is cancelled below
    import signal
    for sig in (signal.SIGINT, signal.SIGTERM):
        asyncio.get_running_loop().add_signal_handler(sig, main.cancel)
    try:
        await asyncio.wait_for(main, timeout=args.duration)
    except (asyncio.TimeoutError, asyncio.CancelledError):
        pass
    finally:
        tr.halted = tr.halted or "stopped"
        for _ in range(3):
            await tr.cancel_all()
            await asyncio.sleep(0.3)
        print(f"stopped: {tr.halted}; P&L ${tr.pnl(None):+.2f}, fills {tr.fills}", flush=True)
        for t in tasks:
            t.cancel()
        await asyncio.wait(tasks, timeout=3)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--live", action="store_true", help="send REAL orders (default: paper)")
    ap.add_argument("--size", type=float, default=1, help="contracts per order")
    ap.add_argument("--max-pos", type=float, default=3, help="max net YES contracts either way, per market")
    ap.add_argument("--max-loss", type=float, default=5.0, help="stop everything at this session loss ($)")
    ap.add_argument("--edge", type=float, default=0.02, help="minimum distance from fair when opening ($)")
    ap.add_argument("--price-err", type=float, default=1.0, help="$ error of our BTC price vs settlement")
    ap.add_argument("--horizon", type=float, default=2.0, help="seconds BTC can move before we requote")
    ap.add_argument("--fee-share", type=float, default=0.5,
                    help="part of the taker fee charged to each opening quote (chance of a taker exit)")
    ap.add_argument("--take-edge", type=float, default=0.01,
                    help="close by taking Kalshi's price when it beats fair by fee + this")
    ap.add_argument("--strategy", choices=["mm", "scalp"], default="mm",
                    help="mm = market making; scalp = momentum micro-scalps")
    ap.add_argument("--scalp-stop", type=float, default=0.03,
                    help="sell at Kalshi's price when it is this far against our entry")
    ap.add_argument("--stop-slip", type=float, default=0.01,
                    help="the stop's sell may fill this far below Kalshi's price at the moment it fired")
    ap.add_argument("--candle-secs", type=float, default=10.0, help="BRTI candle length in seconds")
    ap.add_argument("--candle-count", type=int, default=3,
                    help="completed candles that must show higher highs/lows (or lower) and strong closes")
    ap.add_argument("--scalp-regime", type=float, default=30.0, help="seconds over which direction must build")
    ap.add_argument("--scalp-trend", type=float, default=20.0, help="BRTI must move at least this many $ over it")
    ap.add_argument("--mom-secs", type=float, default=10.0, help="momentum look-back (s)")
    ap.add_argument("--mom-min", type=float, default=12.0, help="BRTI must move this many $ in --mom-secs")
    ap.add_argument("--trend-window", type=float, default=180.0,
                    help="direction = trend of BRTI vs the strike over this many seconds of the window")
    ap.add_argument("--chop-window", type=float, default=60.0,
                    help="chop: look-back for strike crossings (s)")
    ap.add_argument("--chop-band", type=float, default=2.0,
                    help="chop: deadband around the strike ($)")
    ap.add_argument("--chop-cross", type=int, default=2,
                    help="chop: strike crossings in the window that mean chop")
    ap.add_argument("--chop-flips", type=int, default=6,
                    help="chop: up/down flips among the last 10 one-second moves that mean chop")
    ap.add_argument("--scalp-er", type=float, default=0.5,
                    help="clean-move ratio (net / total path) needed to enter")
    ap.add_argument("--scalp-er-exit", type=float, default=0.3,
                    help="below this clean-move ratio the window is choppy: no trading, stop scalping")
    ap.add_argument("--chop-step", type=float, default=5.0,
                    help="seconds between the BRTI samples used for the clean-move ratio")
    ap.add_argument("--chop-wait", type=float, default=5.0,
                    help="after any chop, wait this many seconds of clean movement before trading")
    ap.add_argument("--scalp-build", type=float, default=10.0, help="seconds for the 60-RTI average trend")
    ap.add_argument("--scalp-avg-trend", type=float, default=2.0,
                    help="the 60-RTI average must have moved this many $ our way over --scalp-build")
    ap.add_argument("--scalp-agree", type=float, default=0.7, help="share of ALL exchange books agreeing")
    ap.add_argument("--scalp-agree-move", type=float, default=5.0,
                    help="$ each exchange must have moved our way over the regime window")
    ap.add_argument("--scalp-vol-hi", type=float, default=1.2, help="vol x its 15-min median for a 2c target")
    ap.add_argument("--scalp-tp-step", type=float, default=5.0, help="after N s held the target drops to 1c")
    ap.add_argument("--scalp-entry-ttl", type=float, default=2.0, help="maker entry rests this long after a signal")
    ap.add_argument("--scalp-rev-k", type=float, default=3.0,
                    help="direction lost if BRTI gives back k x its normal 3 s move from its best since entry")
    ap.add_argument("--scalp-max-hold", type=float, default=0, help="0 = no time exit (exits are price/flow based)")
    ap.add_argument("--scalp-flow-exit", type=float, default=2.0,
                    help="exit when Kalshi's top-of-book queue imbalance is this far against us")
    ap.add_argument("--scalp-grace", type=float, default=1.5,
                    help="candle/chop exits only after the position is this many seconds old")
    ap.add_argument("--scalp-allow-loss", action="store_true",
                    help="allow the final close in the last --taker-before seconds below entry")
    ap.add_argument("--scalp-min-time", type=float, default=90, help="no entries in the last N seconds")
    ap.add_argument("--scalp-cooldown", type=float, default=0.5, help="seconds between scalps")
    ap.add_argument("--scalp-window", type=float, default=3.0, help=argparse.SUPPRESS)
    ap.add_argument("--hold-soft", type=float, default=8,
                    help="after N s holding, the closing order goes to the front of Kalshi's book")
    ap.add_argument("--hold-max", type=float, default=20,
                    help="after N s holding, close at Kalshi's price (taker) - never hold long")
    ap.add_argument("--stop-loss", type=float, default=0.05,
                    help="close at Kalshi's price if fair moves this far against our entry")
    ap.add_argument("--thin-depth", type=float, default=200,
                    help="contracts in Kalshi's top 3 levels below which the book counts as thin")
    ap.add_argument("--thin-floor", type=float, default=0.3, help="smallest edge multiplier in a thin book")
    ap.add_argument("--max-behind", type=int, default=1,
                    help="thin book: opening quotes at most this many ticks behind Kalshi's best")
    ap.add_argument("--no-take-exits", dest="take_exits", action="store_false")
    ap.add_argument("--model", choices=["user", "old"], default="user",
                    help="user: Phi(Z) with EWMA 1-second vol (default); old: realized-vol model")
    ap.add_argument("--no-cal", action="store_true", help="quote before the first strike calibration")
    ap.add_argument("--bias", type=float, default=None,
                    help="start with this replica bias ($, our 60 s avg - strike) from an earlier calibration")
    ap.add_argument("--skew", type=float, default=0.02, help="shift quotes by this per contract held")
    ap.add_argument("--momentum", type=float, default=1.0,
                    help="step the bid down by this x the fair drop (ask up on a rise) over --trend-secs")
    ap.add_argument("--trend-secs", type=float, default=2.0)
    ap.add_argument("--edge-vol", type=float, default=2.0,
                    help="edge is at least this x the std dev of 0.5 s fair changes (last 10 s)")
    ap.add_argument("--stop-before", type=float, default=15, help="no new quotes in the last N seconds")
    ap.add_argument("--flatten-before", type=float, default=90,
                    help="from N s before close: no new positions, only work the exit (post-only)")
    ap.add_argument("--taker-before", type=float, default=20,
                    help="from N s before close: close any position at Kalshi's price (taker)")
    ap.add_argument("--both-sides", dest="one_side", action="store_false",
                    help="quote a buy and a sell at the same time (default: one side only)")
    ap.add_argument("--exit-edge", type=float, default=0.0,
                    help="the closing side is quoted this far from fair (0 = at fair)")
    ap.add_argument("--ttl", type=int, default=20, help="orders expire on Kalshi after N s unless refreshed")
    ap.add_argument("--warmup", type=float, default=90, help="seconds of data before quoting")
    ap.add_argument("--duration", type=float, default=3600)
    ap.add_argument("--log", default="mm_log.jsonl")
    args = ap.parse_args()
    logging.basicConfig(level=logging.ERROR)
    try:
        import uvloop
        uvloop.install()
    except ImportError:
        pass
    asyncio.run(amain(args))


if __name__ == "__main__":
    main()
