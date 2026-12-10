"""Replica of the CME CF Bitcoin Real Time Index (BRTI), computed from our own
constituent order books.

Implements CF Benchmarks' "CME CF Real Time Indices Methodology" v17.0
(21 Sep 2026), BRTI parameters (Section 6):

  effective time    every 200 ms
  deviation D       0.5 %
  lambda            1 / (0.3 * utilized depth)
  spacing           dynamic: min(level-based, KDE-based), target levels tau = 100
  order size cap    dynamic: trimmed mean + 5 * winsorized std
  retrieval lag     10 s (venues with older books are dropped)
  potentially erroneous: venue mid > 5 % from median mid is dropped, re-instated < 2.5 %

Steps (Section 4.1): consolidate books -> cap level sizes -> uncross -> bid/ask
price-volume curves on a grid of the spacing -> utilized depth where the mid
spread-volume curve exceeds D -> exponentially weighted mean of the mid
price-volume curve.

This is an independent replica from the books this program receives; CF's own
calculation agent may see slightly different books (connection timing, depth
limits of some public feeds), so expect small differences.
"""

import math
import time
from collections import deque

import numpy as np

D = 0.005
TAU = 100
CAP_K = 5.0
STALE_S = 10.0
ERR_PCT = 0.05
WINDOW_PCT = 0.05     # levels further than this from the venue mid are never needed
PERIOD_S = 0.2


def _winsorize(x):
    """Sorted array -> (trimmed mean, winsorized array) with k = floor(1% n)."""
    n = len(x)
    k = int(math.floor(0.01 * n))
    trimmed = x[k:n - k] if n - 2 * k > 0 else x
    w = x.copy()
    if k:
        w[:k] = x[k]
        w[n - k:] = x[n - k - 1]
    return trimmed.mean(), w


def _sample_counts(ap, bp):
    """Eq. 4a/4b: how many top levels each side contributes to the size sample."""
    ac = max(int(np.searchsorted(ap, 1.05 * ap[0], side="right")), min(len(ap), 50))
    # bids are descending; count levels with price >= 0.95 * best bid
    bc = max(int(np.sum(bp >= 0.95 * bp[0])), min(len(bp), 50))
    return ac, bc


def order_size_cap(ap, asz, bp, bsz):
    """Eq. 4-5 on the uncapped consolidated book."""
    ac, bc = _sample_counts(ap, bp)
    s = np.sort(np.concatenate([bsz[:bc], asz[:ac]]))
    tmean, w = _winsorize(s)
    sd = w.std(ddof=1) if len(w) > 1 else 0.0
    return tmean + CAP_K * sd


def spacing(ap, asz, bp, bsz):
    """Eq. 6-7: dynamic spacing = min(level-based, KDE-mode of lower-liquidity side sizes)."""
    s_lev = min(asz.sum(), bsz.sum()) / TAU
    ac, bc = _sample_counts(ap, bp)
    side = bsz[:bc] if bsz[:bc].sum() < asz[:ac].sum() else asz[:ac]
    x = np.sort(side)
    n = len(x)
    if n < 4:
        s_kde = x[0]
    else:
        _, w = _winsorize(x)
        sd = w.std(ddof=1)
        if sd <= 0:
            s_kde = w[0]
        else:
            h = 1.06 * sd * n ** (-0.2)
            grid = np.linspace(w.min(), w.max(), 512)
            dens = np.exp(-0.5 * ((grid[:, None] - w[None, :]) / h) ** 2).sum(axis=1)
            s_kde = grid[int(np.argmax(dens))]
    return float(min(s_lev, s_kde))


def uncross(ap, asz, bp, bsz):
    """Section 4.1.1 step 2a. Inputs: asks ascending, bids descending (copies)."""
    i = j = 0
    asz, bsz = asz.copy(), bsz.copy()
    while i < len(ap) and j < len(bp) and bp[j] >= ap[i]:
        m = min(asz[i], bsz[j])
        asz[i] -= m
        bsz[j] -= m
        if asz[i] <= 0:
            i += 1
        if bsz[j] <= 0:
            j += 1
    return ap[i:], asz[i:], bp[j:], bsz[j:]


def compute(venue_books):
    """venue_books: list of (bid_prices desc, bid_sizes, ask_prices asc, ask_sizes) numpy arrays.
    Returns (index value, details dict) or (None, reason)."""
    if not venue_books:
        return None, {"error": "no valid venue books"}
    bp = np.concatenate([v[0] for v in venue_books])
    bs = np.concatenate([v[1] for v in venue_books])
    ap = np.concatenate([v[2] for v in venue_books])
    as_ = np.concatenate([v[3] for v in venue_books])
    # aggregate equal prices across venues
    ap, inv = np.unique(ap, return_inverse=True)
    as_ = np.bincount(inv, weights=as_)
    bpu, inv = np.unique(bp, return_inverse=True)
    bsu = np.bincount(inv, weights=bs)
    bp, bs = bpu[::-1], bsu[::-1]   # descending

    cap = order_size_cap(ap, as_, bp, bs)
    as_c, bs_c = np.minimum(as_, cap), np.minimum(bs, cap)
    ap, as_c, bp, bs_c = uncross(ap, as_c, bp, bs_c)
    if len(ap) == 0 or len(bp) == 0:
        return None, {"error": "book consumed by uncrossing"}
    s = spacing(ap, as_c, bp, bs_c)
    if not s > 0:
        return None, {"error": "bad spacing"}

    ca, cb = np.cumsum(as_c), np.cumsum(bs_c)
    vmax = min(ca[-1], cb[-1])
    n = int(math.floor(vmax / s))
    if n < 1:
        return None, {"error": "book thinner than spacing"}
    v = s * np.arange(1, n + 1)
    # marginal price for volume v: first level whose cumulative size >= v
    ask_pv = ap[np.minimum(np.searchsorted(ca, v - 1e-12, side="left"), len(ap) - 1)]
    bid_pv = bp[np.minimum(np.searchsorted(cb, v - 1e-12, side="left"), len(bp) - 1)]
    mid_pv = (ask_pv + bid_pv) / 2
    mid_sv = ask_pv / mid_pv - 1
    ok = mid_sv <= D
    # utilized depth: largest grid volume before the spread curve first exceeds D (min s)
    first_bad = int(np.argmin(ok)) if not ok.all() else n
    m = max(first_bad, 1)
    vt = v[m - 1]
    lam = 1.0 / (0.3 * vt)
    w = lam * np.exp(-lam * v[:m])
    value = float((mid_pv[:m] * w).sum() / w.sum())
    return value, {"utilized_depth": float(vt), "spacing": s, "size_cap": float(cap),
                   "points": m, "venues": len(venue_books)}


class BRTIReplica:
    """Keeps the replica updated every 200 ms from the live constituent books."""

    def __init__(self, books, venues, feeds=None):
        self.books = books          # shared (exchange, pair) -> Book
        self.venues = venues        # CF constituent exchange names
        self.feeds = feeds or {}    # (exchange, pair) -> Feed (for connection state)
        self.flagged = set()        # venues currently excluded as potentially erroneous
        self.value = None
        self.details = {}
        self.ts = None
        self.history = deque()      # (ts, value) every 200 ms, last ~20 min
        self.per_second = {}        # whole second -> value at that second
        self.calc_ms = None

    def _venue_arrays(self, now):
        out, mids, used = [], {}, []
        for ex in self.venues:
            b = self.books.get((ex, "BTC/USD"))
            if b is None or not b.bids or not b.asks:
                continue
            f = self.feeds.get((ex, "BTC/USD"))
            fresh = (f is not None and f.connected) or (now - b.last_ts <= STALE_S)
            if not fresh or now - b.last_ts > STALE_S * 6:
                continue
            bb, ba = b.best_bid(), b.best_ask()
            if bb >= ba:            # crossed venue book -> erroneous
                continue
            mids[ex] = (bb + ba) / 2
        if not mids:
            return out, used
        med = float(np.median(list(mids.values())))
        for ex, mid in mids.items():
            dev = abs(mid / med - 1)
            if ex in self.flagged:
                if dev < ERR_PCT / 2:
                    self.flagged.discard(ex)
                else:
                    continue
            elif dev > ERR_PCT:
                self.flagged.add(ex)
                continue
            b = self.books[(ex, "BTC/USD")]
            lo, hi = mid * (1 - WINDOW_PCT), mid * (1 + WINDOW_PCT)
            bk = b.bids.irange(minimum=lo, reverse=True)
            bp = np.fromiter(bk, float)
            bs = np.fromiter((b.bids[p] for p in bp), float, len(bp))
            ak = b.asks.irange(maximum=hi)
            ap = np.fromiter(ak, float)
            as_ = np.fromiter((b.asks[p] for p in ap), float, len(ap))
            if len(bp) and len(ap):
                out.append((bp, bs, ap, as_))
                used.append(ex)
        return out, used

    def update(self):
        t0 = time.perf_counter()
        now = time.time()
        arrays, used = self._venue_arrays(now)
        value, det = compute(arrays)
        self.calc_ms = (time.perf_counter() - t0) * 1000
        det["used"] = used
        self.details = det
        if value is None:
            return None
        self.value, self.ts = value, now
        self.history.append((now, value))
        while self.history and now - self.history[0][0] > 1200:
            self.history.popleft()
        sec = int(now)
        if sec not in self.per_second:     # first calculation in each second
            self.per_second[sec] = value
            for k in [k for k in self.per_second if k < sec - 1200]:
                del self.per_second[k]
        return value

    def avg60(self, end_sec):
        """Simple average of the 60 one-second values for seconds (end-60, end] (Kalshi rule)."""
        vals = [self.per_second[s] for s in range(end_sec - 59, end_sec + 1) if s in self.per_second]
        return (sum(vals) / len(vals), len(vals)) if vals else (None, 0)

    async def run(self):
        import asyncio
        while True:
            await asyncio.sleep(PERIOD_S - (time.time() % PERIOD_S))
            try:
                self.update()
            except Exception as e:  # noqa: BLE001
                self.details = {"error": repr(e)[:200]}
