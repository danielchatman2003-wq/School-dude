"""BTC volatility from the live feeds.

Everything is recomputed every second.

LIVE vol per book: an exponentially weighted realized vol updated on every
1-second mid-price return, with a 30-second half-life:

    var = lam * var + (1 - lam) * r^2,   lam = 0.5 ** (1 / 30)
    live vol = sqrt(var * seconds per year)

so it reacts within seconds and fades a burst by half every 30 s.

Window realized volatility (RV) per book: the mid price is sampled once a
second, and RV over a window is

    sqrt( sum(log-return^2) / seconds covered * seconds per year )

annualized on a 24/7 calendar (crypto never closes) and shown in percent, the
same convention as Deribit's DVOL. Windows: 1, 5 and 15 minutes. Until a window
has filled, it is computed over the time covered so far.

The CF composite is the median mid of the CF constituents' BTC/USD books that
updated in the last 2 seconds, so no single venue's noise or outage drives it.

Implied volatility: Deribit's DVOL index (30-day forward-looking BTC implied
vol), streamed by the Deribit feed into `IMPLIED`.

Note: 1-second sampling picks up bid/ask bounce, which pushes the 1-minute RV of
wide-spread or slow venues (Gemini, LMAX) above the others; the 5/15-minute
figures and the composite are steadier.
"""

import asyncio
import math
import statistics
import time
from collections import deque

YEAR_S = 365 * 24 * 3600
WINDOWS = (60, 300, 900)
SAMPLE_S = 1.0
HALF_LIFE_S = 30.0
LAM = 0.5 ** (SAMPLE_S / HALF_LIFE_S)
WARMUP = 10  # returns before the live vol is shown
COMPOSITE = ("CF composite", "BTC/USD")
STALE_S = 2.0

RV: dict = {}        # key -> RealizedVol (key = (exchange, pair) or COMPOSITE)
IMPLIED: dict = {}   # name -> (value %, exchange timestamp), e.g. "DVOL"


class RealizedVol:
    __slots__ = ("last_price", "last_ts", "rets", "first_ts", "mid", "var", "n")

    def __init__(self):
        self.last_price = None
        self.last_ts = None
        self.rets = deque()   # (ts, log return)
        self.first_ts = None
        self.mid = None
        self.var = 0.0        # EWMA variance per second
        self.n = 0

    def add(self, ts, price):
        self.mid = price
        if self.first_ts is None:
            self.first_ts = ts
        if self.last_price is not None and price > 0:
            r = math.log(price / self.last_price)
            self.rets.append((ts, r))
            # per-second variance (scale if a sample was late/skipped)
            dt = max(ts - self.last_ts, 1e-3) if self.last_ts else SAMPLE_S
            r2 = r * r / dt * SAMPLE_S
            self.n += 1
            if self.n <= WARMUP:
                self.var += (r2 - self.var) / self.n   # plain mean while warming up
            else:
                self.var = LAM * self.var + (1 - LAM) * r2
        self.last_price = price
        self.last_ts = ts
        while self.rets and ts - self.rets[0][0] > WINDOWS[-1]:
            self.rets.popleft()

    def live(self):
        """Live (EWMA) annualized vol in %, or None while warming up."""
        if self.n < WARMUP:
            return None
        return math.sqrt(self.var / SAMPLE_S * YEAR_S) * 100

    def rv(self, window, now):
        """Annualized realized vol in %, or None if there is under 10 s of data."""
        covered = min(window, now - self.first_ts) if self.first_ts else 0
        if covered < 10:
            return None
        ss = sum(r * r for t, r in self.rets if now - t <= window)
        return math.sqrt(ss / covered * YEAR_S) * 100

    def dollar_sigma(self, seconds=1.0):
        """1-sigma expected price move over `seconds`, in the quote currency, from live vol."""
        v = self.live()
        if v is None or self.mid is None:
            return None
        return self.mid * v / 100 * math.sqrt(seconds / YEAR_S)

    def snapshot(self, now):
        out = {"live_vol": self.live(), "sigma_per_s": self.dollar_sigma(1),
               "sigma_per_min": self.dollar_sigma(60)}
        out.update({f"rv_{w // 60}m": self.rv(w, now) for w in WINDOWS})
        return out


def sample(books, cf_venues):
    """Take one mid-price sample from every live book (+ the CF composite)."""
    now = time.time()
    cf_mids = []
    for k, b in books.items():
        if not (b.bids and b.asks) or now - b.last_ts > 60:
            continue
        mid = (b.best_bid() + b.best_ask()) / 2
        (RV.get(k) or RV.setdefault(k, RealizedVol())).add(now, mid)
        if k[0] in cf_venues and k[1] == "BTC/USD" and now - b.last_ts <= STALE_S:
            cf_mids.append(mid)
    if cf_mids:
        (RV.get(COMPOSITE) or RV.setdefault(COMPOSITE, RealizedVol())).add(
            now, statistics.median(cf_mids))


async def sampler(books, cf_venues, sink=None):
    """Sample every second on the wall clock; optionally pass rows to `sink`."""
    while True:
        await asyncio.sleep(SAMPLE_S - time.time() % SAMPLE_S)
        sample(books, cf_venues)
        if sink:
            now = time.time()
            for (ex, pair), r in RV.items():
                sink({"exchange": ex, "pair": pair, "ts": now, "mid": r.mid, **r.snapshot(now)})
            for name, (v, ts) in IMPLIED.items():
                sink({"index": name, "ts": now, "exch_ts": ts, "implied_vol": v})
