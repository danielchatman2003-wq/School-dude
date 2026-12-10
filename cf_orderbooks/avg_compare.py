"""Which 60-second average lands closest to Kalshi's number? (read-only)

Kalshi's 15-minute BTC markets settle on "the simple average of the sixty seconds of
CF Benchmarks' BRTI" before the close: 60 RTI prices, one per second, averaged and
rounded to 2 decimals. The same number becomes the next market's strike.

This streams every book we have and builds several candidate per-second prices:

  our_rti        OUR OWN index: the CF methodology run on every book (our_index.py)
  our_rti_cal    the same, continuously calibrated to Kalshi's published averages
  cf_brti        our replica of BRTI (the 7 CF constituent books, CF methodology)
  cf_median      median mid of the 7 CF constituent books
  all_median     median mid of EVERY book (CF + Binance, Bybit, OKX, Bitget, Deribit,
                 Coinbase US perp, Kalshi perp, Hyperliquid), each corrected by its
                 running premium/discount to cf_median (USDT pairs and perps don't trade at
                 the BRTI level)
  all_mean       trimmed mean of the same corrected mids
  all_vw         the corrected mids weighted by each book's 1-minute traded dollars
  fast           the corrected median of the fastest venues only

For each one it takes 60 one-second prices, averages them, and compares against
  1. Kalshi's own rolling 60 s BRTI average (live_data series, one point per second)
  2. Kalshi's official settlement value of every market that closes during the run.

Run:
  python -m cf_orderbooks.avg_compare --duration 900
"""

import argparse
import asyncio
import calendar
import json
import logging
import math
import statistics
import time
import urllib.parse
import urllib.request

from . import trades
from .brti import BRTIReplica
from .constituents import constituents
from .feeds import CF_EXTRA_CONNECTIONS, FEEDS
from .feeds_extra import EXTRA_VENUES
from .kalshi import REST, SERIES, UA, perp_venues
from .our_index import OurIndex

TICK = 0.2
BASIS_TAU = 60.0
FAST = [("kalshi_perp", "BTC-PERP"), ("binance", "BTCUSDT-PERP"), ("binance", "BTC/USDT"),
        ("bybit", "BTCUSDT-PERP"), ("bybit", "BTC/USDT"), ("coinbase", "BTC/USD"), ("okx", "BTCUSDT-PERP")]
NAMES = ["our_rti", "our_rti_cal", "cf_brti", "cf_median", "all_median", "all_mean", "all_vw", "fast"]


def get(path, params=None):
    url = REST + path + ("?" + urllib.parse.urlencode(params) if params else "")
    with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=10) as r:
        return json.loads(r.read())


class Estimators:
    def __init__(self, books, cf_keys, rep, idx):
        self.books, self.cf_keys, self.rep, self.idx = books, set(cf_keys), rep, idx
        self.basis = {}
        self.ticks = {n: {} for n in NAMES}   # name -> second -> [values in that second]

    def _mids(self, now):
        out = {}
        for k, b in self.books.items():
            if b.bids and b.asks and now - b.last_ts < 5:
                bb, ba = b.best_bid(), b.best_ask()
                if bb < ba:
                    out[k] = (bb + ba) / 2
        return out

    def step(self, now):
        ref = self.rep.value
        if ref is None:
            return
        mids = self._mids(now)
        cf = [mids[k] for k in self.cf_keys if k in mids]
        if not cf:
            return
        ref = statistics.median(cf)   # anchor premiums to the CF median, not our replica
        a = 1 - math.exp(-TICK / BASIS_TAU)
        adj = {}
        for k, m in mids.items():
            d = m - ref
            if k in self.cf_keys:
                adj[k] = m      # CF USD books need no correction
                continue
            self.basis[k] = d if k not in self.basis else self.basis[k] + a * (d - self.basis[k])
            adj[k] = m - self.basis[k]
        vals = {"cf_brti": self.rep.value, "cf_median": ref}
        if self.idx.value is not None:
            vals["our_rti"] = self.idx.value
            vals["our_rti_cal"] = self.idx.value_cal
        allv = sorted(adj.values())
        if allv:
            vals["all_median"] = statistics.median(allv)
            cut = len(allv) // 5
            core = allv[cut:len(allv) - cut] or allv
            vals["all_mean"] = sum(core) / len(core)
            w = [(adj[k], max(trades.TRADES[k].flow(now)[0], 1.0) if k in trades.TRADES else 1.0)
                 for k in adj]
            vals["all_vw"] = sum(v * x for v, x in w) / sum(x for _, x in w)
        fv = [adj[k] for k in FAST if k in adj]
        if fv:
            vals["fast"] = statistics.median(fv)
        sec = int(now)
        for n, v in vals.items():
            if v is not None:
                self.ticks[n].setdefault(sec, []).append(v)

    def per_second(self, name, sec, how):
        xs = self.ticks[name].get(sec)
        if not xs:
            return None
        return xs[0] if how == "first" else xs[-1] if how == "last" else sum(xs) / len(xs)

    def avg60(self, name, end_sec, window, how):
        """window "incl": seconds end-59..end ; "excl": end-60..end-1."""
        secs = range(end_sec - 59, end_sec + 1) if window == "incl" else range(end_sec - 60, end_sec)
        v = [self.per_second(name, s, how) for s in secs]
        v = [x for x in v if x is not None]
        return sum(v) / len(v) if len(v) == 60 else None


VARIANTS = [(w, h) for w in ("incl", "excl") for h in ("first", "last", "mean")]


async def ticker_loop(est):
    while True:
        await asyncio.sleep(TICK - time.time() % TICK)
        try:
            est.step(time.time())
        except Exception as e:  # noqa: BLE001
            logging.warning("estimator: %r", e)


async def poll_series(est, series_pts, idx):
    seen = set()
    while True:
        await asyncio.sleep(1)
        try:
            mk = get("/markets", {"series_ticker": SERIES, "status": "open"})["markets"]
            if not mk:
                continue
            ev = mk[0]["event_ticker"]
            d = await asyncio.to_thread(get, f"/live_data/events/{ev}", {"range": "15min"})
        except Exception:  # noqa: BLE001
            continue
        for p in d["live_data"]["details"]["timeseries"][-5:]:
            if p["t"] not in seen:
                seen.add(p["t"])
                series_pts.append((p["t"] // 1000, float(p["v"])))
                idx.calibrate(p["t"] // 1000, float(p["v"]))


def settled_markets(t0, t1):
    out = []
    try:
        ms = get("/markets", {"series_ticker": SERIES, "status": "settled", "limit": 20})["markets"]
    except Exception:  # noqa: BLE001
        return out
    for m in ms:
        ct = m["close_time"]
        end = calendar.timegm(time.strptime(ct, "%Y-%m-%dT%H:%M:%SZ"))
        if t0 + 75 <= end <= t1 and m.get("expiration_value"):
            out.append((m["ticker"], end, float(m["expiration_value"])))
    return out


def report(est, series_pts, settles):
    lines = []
    # 1. vs Kalshi's rolling series
    lines.append("vs Kalshi's rolling 60 s BRTI average (one point per second):")
    lines.append(f"  {'estimator':<11} {'best window/sample':<20} {'n':>4} {'mean |err| $':>13} {'bias $':>8} {'max |err| $':>12}")
    best_var = {}
    for n in NAMES:
        best = None
        for w, h in VARIANTS:
            errs = []
            for t, v in series_pts:
                a = est.avg60(n, t, w, h)
                if a is not None:
                    errs.append(a - v)
            if len(errs) >= 10:
                mae = sum(abs(e) for e in errs) / len(errs)
                if best is None or mae < best[0]:
                    best = (mae, w, h, errs)
        if best:
            mae, w, h, errs = best
            best_var[n] = (w, h)
            lines.append(f"  {n:<11} {w + ' / ' + h:<20} {len(errs):>4} {mae:>13.2f} "
                         f"{sum(errs) / len(errs):>+8.2f} {max(abs(e) for e in errs):>12.2f}")
        else:
            lines.append(f"  {n:<11} not enough data")
    # 2. vs official settlements
    if settles:
        lines.append("")
        lines.append("vs Kalshi's OFFICIAL settlement values (rounded to cents):")
        hdr = "  " + f"{'market':<26} {'official':>10}" + "".join(f" {n:>12}" for n in NAMES)
        lines.append(hdr)
        for tk, end, val in settles:
            row = f"  {tk:<26} {val:>10.2f}"
            for n in NAMES:
                w, h = best_var.get(n, ("incl", "first"))
                a = est.avg60(n, end, w, h)
                row += f" {round(a, 2) - val:>+12.2f}" if a is not None else f" {'-':>12}"
            lines.append(row)
        lines.append("  (columns = our average minus the official value)")
    return "\n".join(lines)


async def amain(args):
    books, cons = {}, constituents()
    cf = [FEEDS[ex](cons[ex], books) for ex in cons]
    feeds = list(cf)
    feeds += [cls(cons[ex], books) for ex in cons for cls in CF_EXTRA_CONNECTIONS.get(ex, [])]
    venues = {**EXTRA_VENUES, **perp_venues()}
    feeds += [cls(None, books) for classes in venues.values() for cls in classes]
    cf_map = {(f.name, p): f for f in cf for p in f.pairs.values()}
    rep = BRTIReplica(books, list(cons), cf_map)
    idx = OurIndex(books, list(cons))
    est = Estimators(books, [(ex, "BTC/USD") for ex in cons], rep, idx)
    series_pts = []
    t0 = time.time()
    tasks = [asyncio.create_task(f.run()) for f in feeds]
    tasks += [asyncio.create_task(rep.run()), asyncio.create_task(idx.run()),
              asyncio.create_task(ticker_loop(est)),
              asyncio.create_task(poll_series(est, series_pts, idx))]
    next_print = t0 + args.every
    while time.time() - t0 < args.duration:
        await asyncio.sleep(1)
        if time.time() >= next_print:
            next_print += args.every
            print(time.strftime("%H:%M:%S", time.gmtime()), "UTC")
            print(report(est, series_pts, settled_markets(t0, time.time())), flush=True)
    await asyncio.sleep(20)  # let the last settlement publish
    print("\nFINAL", time.strftime("%H:%M:%S", time.gmtime()), "UTC")
    print(report(est, series_pts, settled_markets(t0, time.time())), flush=True)
    for t in tasks:
        t.cancel()
    await asyncio.wait(tasks, timeout=3)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--duration", type=float, default=900)
    ap.add_argument("--every", type=float, default=300, help="print the comparison this often (s)")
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
