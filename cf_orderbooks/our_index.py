"""Our own CF-Benchmarks-style BTC index, built from EVERY book we stream.

CF's BRTI uses only its 7 constituent exchanges. This index runs the same CF
methodology (consolidated order book -> order-size cap -> uncross -> price-volume
curves -> utilized depth -> exponentially weighted mid; see brti.py) on all our
books: the 7 CF exchanges plus Binance, Bybit, OKX, Bitget, Deribit, Coinbase's US
perp and Kalshi's BTC perp.

Non-CF books don't trade at the BRTI level (USDT pairs, perpetual premiums), so
each one's whole book is shifted by its running premium to the median mid of the
CF exchanges (exponential average, 60 s time constant). A book only joins after
30 s of premium history. Sizes are converted to BTC.

Optionally it calibrates itself to Kalshi: Kalshi publishes its rolling 60 s BRTI
average (about 1.7 s late). `calibrate()` keeps a running average of how far our
60 s average sits from Kalshi's and `value_cal` subtracts it. It only ever uses
points Kalshi has already published.
"""

import math
import statistics
import time
from collections import deque

import numpy as np

from .brti import ERR_PCT, PERIOD_S, STALE_S, WINDOW_PCT, compute

BASIS_TAU = 60.0
WARMUP_S = 30.0
EXCLUDE = {"hyperliquid"}            # ~300 ms behind from the US: hurts more than it helps
QTY_IN_USD = {("deribit", "BTC-PERP")}
CAL_ALPHA = 0.05                     # weight of each new Kalshi point in the calibration


class OurIndex:
    def __init__(self, books, cf_venues, exclude=EXCLUDE):
        self.books = books
        self.cf_keys = {(ex, "BTC/USD") for ex in cf_venues}
        self.exclude = set(exclude)
        self.basis = {}          # key -> (premium vs CF median, first seen ts)
        self.last_t = None
        self.value = None
        self.value_cal = None
        self.offset = 0.0        # our avg60 - Kalshi's, running average
        self.n_cal = 0
        self.used = []
        self.details = {}
        self.calc_ms = None
        self.history = deque()
        self.per_second = {}
        self.per_second_cal = {}

    def _mids(self, now):
        out = {}
        for k, b in self.books.items():
            if k[0] in self.exclude or k[1].endswith("EUR"):
                continue
            if not b.bids or not b.asks or now - b.last_ts > STALE_S:
                continue
            bb, ba = b.best_bid(), b.best_ask()
            if bb < ba:
                out[k] = (bb + ba) / 2
        return out

    def update(self):
        t0 = time.perf_counter()
        now = time.time()
        mids = self._mids(now)
        cf = [m for k, m in mids.items() if k in self.cf_keys]
        if not cf:
            return None
        ref = statistics.median(cf)
        dt = PERIOD_S if self.last_t is None else min(now - self.last_t, 5.0)
        self.last_t = now
        a = 1 - math.exp(-dt / BASIS_TAU)
        arrays, used = [], []
        for k, mid in mids.items():
            if k in self.cf_keys:
                shift = 0.0
            else:
                d = mid - ref
                if k not in self.basis:
                    self.basis[k] = [d, now]
                else:
                    self.basis[k][0] += a * (d - self.basis[k][0])
                if now - self.basis[k][1] < WARMUP_S:
                    continue
                shift = self.basis[k][0]
            m = mid - shift
            if abs(m / ref - 1) > ERR_PCT:
                continue
            b = self.books[k]
            lo, hi = mid * (1 - WINDOW_PCT), mid * (1 + WINDOW_PCT)
            bp = np.fromiter(b.bids.irange(minimum=lo, reverse=True), float)
            ap = np.fromiter(b.asks.irange(maximum=hi), float)
            if not len(bp) or not len(ap):
                continue
            bs = np.fromiter((b.bids[p] for p in bp), float, len(bp))
            as_ = np.fromiter((b.asks[p] for p in ap), float, len(ap))
            if k in QTY_IN_USD:
                bs, as_ = bs / bp, as_ / ap
            arrays.append((bp - shift, bs, ap - shift, as_))
            used.append(k)
        value, det = compute(arrays)
        self.calc_ms = (time.perf_counter() - t0) * 1000
        self.used, self.details = used, det
        if value is None:
            return None
        self.value = value
        self.value_cal = value - self.offset
        self.history.append((now, value))
        while self.history and now - self.history[0][0] > 1200:
            self.history.popleft()
        sec = int(now)
        if sec not in self.per_second:
            self.per_second[sec] = value
            self.per_second_cal[sec] = self.value_cal
            for k in [k for k in self.per_second if k < sec - 1200]:
                del self.per_second[k]
                self.per_second_cal.pop(k, None)
        return value

    def avg60(self, end_sec, calibrated=False):
        src = self.per_second_cal if calibrated else self.per_second
        vals = [src[s] for s in range(end_sec - 59, end_sec + 1) if s in src]
        return (sum(vals) / len(vals), len(vals)) if vals else (None, 0)

    def calibrate(self, t_sec, kalshi_value):
        """Feed one published Kalshi rolling-average point (time in whole seconds)."""
        ours, n = self.avg60(t_sec)
        if n < 60:
            return
        err = ours - kalshi_value
        self.offset = err if self.n_cal == 0 else self.offset + CAL_ALPHA * (err - self.offset)
        self.n_cal += 1

    async def run(self):
        import asyncio
        import logging
        while True:
            await asyncio.sleep(PERIOD_S - (time.time() % PERIOD_S))
            try:
                self.update()
            except Exception as e:  # noqa: BLE001
                logging.warning("our index: %r", e)
