"""Kalshi BTC 15-minute market vs our BRTI replica: live dashboard + speed report.

    export KALSHI_API_KEY_ID=...            # your key id
    export KALSHI_PRIVATE_KEY_PATH=...      # path to the private key PEM
    python -m cf_orderbooks.kalshi_test --duration 600 --log kalshi_test.jsonl

What it measures:
  1. BRTI: our replica (every 200 ms, from the 7 constituent books) vs Kalshi's
     own BRTI 60-second-average series (polled every second): accuracy and how
     late Kalshi's series arrives.
  2. Kalshi WebSocket speed: the shared host vs the dedicated host, raced on
     identical order-book messages; and receive time vs Kalshi's ts_ms.
  3. Lead/lag at 50 ms resolution, for every book (CF venues plus Binance, Bybit,
     Deribit, OKX, Bitget, Hyperliquid, Coinbase's US perp and Kalshi's own BTC perp): how far each venue's price leads our BRTI and the
     Kalshi YES price.
  4. FAST BRTI: the median of the lead venues' mids, each corrected by its
     running basis to BRTI (perps trade at a premium). It anticipates BRTI before
     the slower constituent books move. Fair value is priced both off BRTI and off
     the fast BRTI, and each is tested for how far it leads Kalshi's YES price.

Read-only: it never places orders.
"""

import argparse
import asyncio
import json
import math
import statistics
import sys
import time

from .brti import BRTIReplica
from .constituents import constituents
import numpy as np

from .feeds import CF_EXTRA_CONNECTIONS, FEEDS
from .feeds_extra import EXTRA_VENUES
from .kalshi import KalshiAuth, KalshiFeed, KalshiPerp, rest_get
from .vol import RealizedVol

YEAR_S = 365 * 24 * 3600
STEP = 0.05         # analysis sample period (s)
BASIS_TAU = 60.0    # basis EMA time constant (s)
# venues that moved together with Kalshi's YES price (0 ms lag) in the Dec 2026 test
DEFAULT_LEAD = ["kalshi_perp:BTC-PERP", "binance:BTCUSDT-PERP", "binance:BTC/USDT",
                "bybit:BTCUSDT-PERP", "bybit:BTC/USDT", "coinbase:BTC/USD", "okx:BTCUSDT-PERP"]


def phi(x):
    return 0.5 * (1 + math.erf(x / math.sqrt(2)))


def fair_yes(rep, rv, book, now, spot=None, vol=None):
    """P(60 s average of BRTI before close >= strike), from our replica and its vol.
    `spot` replaces the current BRTI (e.g. with the fast BRTI) for the unobserved part;
    `vol` (annualized %) replaces our realized vol."""
    S, K = (spot if spot is not None else rep.value), book.strike
    if S is None or K is None:
        return None
    if vol is None:
        vol = rv.rv(300, now) or rv.live()
    if not vol:
        return None
    sig = S * vol / 100 / math.sqrt(YEAR_S)          # $ per sqrt(second)
    close = int(book.close_ts)
    if now < close - 60:
        mean = S
        var = sig ** 2 * ((close - 60 - now) + 60 / 3)
    else:
        obs = [rep.per_second[s] for s in range(close - 59, int(now) + 1) if s in rep.per_second]
        n_rem = max(60 - len(obs), 0)
        mean = (sum(obs) + S * n_rem) / 60
        var = sig ** 2 * n_rem ** 3 / 3 / 3600
    if var <= 0:
        return 1.0 if mean >= K else 0.0
    return phi((mean - K) / math.sqrt(var))


def implied_vol(rep, book, now, price, spot=None):
    """The annualized vol (%) at which our model's YES probability equals `price`
    (Kalshi's YES mid): the volatility Kalshi's traders are pricing in."""
    if price is None or not 0.02 < price < 0.98:
        return None   # near 0 or 1 the price says almost nothing about vol
    f = lambda v: fair_yes(rep, None, book, now, spot, vol=v)  # noqa: E731
    lo, hi = 1.0, 400.0
    flo, fhi = f(lo), f(hi)
    if flo is None or fhi is None or not min(flo, fhi) <= price <= max(flo, fhi):
        return None
    up = fhi > flo
    for _ in range(40):
        mid = (lo + hi) / 2
        if (f(mid) < price) == up:
            lo = mid
        else:
            hi = mid
    return (lo + hi) / 2


class Recorder:
    def __init__(self, path):
        self.f = open(path, "a", buffering=1 << 20) if path else None
        self.race = {}            # message key -> {host: recv}
        self.ws_lat = {"shared": [], "dedicated": []}
        self.kalshi_brti = []     # (t, v, arrival delay, our avg60 at t)
        self.series = []          # dict rows every STEP seconds
        self.lat = {}             # book key -> exchange-ts-to-receive latencies (ms)
        self.keys = []            # book keys, in a fixed order

    def write(self, rec):
        if self.f:
            self.f.write(json.dumps(rec) + "\n")

    def on_kalshi(self, typ, feed, m, recv):
        msg = m.get("msg", {})
        if typ == "orderbook_delta":
            key = (msg.get("market_ticker"), msg.get("clock"), msg.get("price_dollars"),
                   msg.get("side"), msg.get("delta_fp"))
            self.race.setdefault(key, {})[feed.host] = recv
            if msg.get("ts_ms"):
                self.ws_lat[feed.host].append(recv - msg["ts_ms"] / 1000)
        if feed.host == "shared":
            self.write({"src": "kalshi", "type": typ, "recv": recv, "msg": msg})


async def poll_kalshi_brti(rep, rec, feed):
    seen = set()
    while True:
        await asyncio.sleep(1)
        b = feed.current
        if b is None:
            continue
        ev = b.ticker.rsplit("-", 1)[0]
        try:
            d = await asyncio.to_thread(rest_get, f"/live_data/events/{ev}", {"range": "15min"})
        except Exception:  # noqa: BLE001
            continue
        now = time.time()
        for p in d["live_data"]["details"]["timeseries"][-5:]:
            if p["t"] in seen:
                continue
            seen.add(p["t"])
            ours, n = rep.avg60(p["t"] // 1000)
            rec.kalshi_brti.append((p["t"] / 1000, p["v"], now - p["t"] / 1000, ours if n == 60 else None))
            rec.write({"src": "kalshi_brti", "t": p["t"] / 1000, "v": p["v"], "recv": now,
                       "our_avg60": ours if n == 60 else None})


class FastBRTI:
    """Median of lead venues' mids, each minus its EMA basis to BRTI."""

    def __init__(self, books, lead_keys):
        self.books, self.lead = books, lead_keys
        self.basis = {}
        self.value = None

    def update(self, brti, now):
        a = 1 - math.exp(-STEP / BASIS_TAU)
        adj = []
        for k in self.lead:
            b = self.books.get(k)
            if b is None or not b.bids or not b.asks or now - b.last_ts > 5:
                continue
            mid = (b.best_bid() + b.best_ask()) / 2
            d = mid - brti
            self.basis[k] = d if k not in self.basis else self.basis[k] + a * (d - self.basis[k])
            adj.append(mid - self.basis[k])
        self.value = statistics.median(adj) if adj else None
        return self.value


async def sampler(rep, rv, feed, rec, books, fast):
    rec.keys = sorted(books)
    last_sec = None
    while True:
        await asyncio.sleep(STEP - time.time() % STEP)
        now = time.time()
        if rep.value is None:
            continue
        if int(now) != last_sec:
            last_sec = int(now)
            rv.add(now, rep.value)
        fv = fast.update(rep.value, now)
        b = feed.current
        fair = fair_yes(rep, rv, b, now) if b else None
        ffair = fair_yes(rep, rv, b, now, spot=fv) if b and fv else None
        mids = []
        for k in rec.keys:
            bk = books[k]
            mids.append((bk.best_bid() + bk.best_ask()) / 2 if bk.bids and bk.asks else None)
            if bk.exch_ts and now - bk.last_ts < 1:
                rec.lat.setdefault(k, []).append((bk.last_ts - bk.exch_ts) * 1000)
        ym = b.yes_mid() if b else None
        iv = implied_vol(rep, b, now, ym) if b else None
        rvol = rv.rv(300, now) or rv.live()
        row = {"ts": now, "brti": rep.value, "fast": fv, "fair": fair, "fast_fair": ffair,
               "iv_kalshi": iv, "rv": rvol,
               "yes_mid": b.yes_mid() if b else None, "yes_bid": b.yes_bid() if b else None,
               "yes_ask": b.yes_ask() if b else None, "market": b.ticker if b else None, "mids": mids}
        rec.series.append(row)
        rec.write({"src": "sample", **row})


def _xcorr_lead(x, y, max_lag):
    """Lag L (steps) maximizing corr(dx[t], dy[t+L]); positive L = x moves first."""
    x, y = np.asarray(x, float), np.asarray(y, float)
    ok = ~(np.isnan(x) | np.isnan(y))
    if ok.sum() < 200:
        return None
    dx, dy = np.diff(x), np.diff(y)
    dx[np.isnan(dx)] = 0
    dy[np.isnan(dy)] = 0
    best = None
    for L in range(-max_lag, max_lag + 1):
        a, b = (dx[:len(dx) - L], dy[L:]) if L >= 0 else (dx[-L:], dy[:len(dy) + L])
        if a.std() == 0 or b.std() == 0:
            continue
        c = float(np.corrcoef(a, b)[0, 1])
        if best is None or c > best[1]:
            best = (L, c)
    return best


def lead_table(rec):
    """Per-book lead over our BRTI and over Kalshi's YES mid (same market only)."""
    rows = rec.series
    if len(rows) < 300:
        return []
    brti = [r["brti"] for r in rows]
    out = []
    # Kalshi comparisons only within the dominant market to avoid the roll jump
    mk = statistics.mode([r["market"] for r in rows if r["market"]])
    idx = [i for i, r in enumerate(rows) if r["market"] == mk]
    yes = [rows[i]["yes_mid"] if rows[i]["yes_mid"] is not None else np.nan for i in idx]
    for j, k in enumerate(rec.keys):
        m = [r["mids"][j] if r["mids"][j] is not None else np.nan for r in rows]
        vb = _xcorr_lead(m, brti, int(3 / STEP))
        vk = _xcorr_lead([m[i] for i in idx], yes, int(5 / STEP))
        out.append((f"{k[0]}:{k[1]}", vb, vk))
    for name in ("brti", "fast", "fair", "fast_fair"):
        s = [rows[i][name] if rows[i][name] is not None else np.nan for i in idx]
        out.append((name.upper(), None, _xcorr_lead(s, yes, int(5 / STEP))))
    return out


def report(rec, rep):
    out = ["", "=" * 78, "SPEED REPORT", "=" * 78]
    both = [v for v in rec.race.values() if len(v) == 2]
    if both:
        d = [(v["dedicated"] - v["shared"]) * 1000 for v in both]
        first_ded = sum(1 for x in d if x < 0) / len(d) * 100
        out.append(f"Kalshi hosts, {len(both)} identical book messages: dedicated arrives first "
                   f"{first_ded:.0f}% of the time; median (dedicated - shared) = {statistics.median(d):+.1f} ms")
    for h, xs in rec.ws_lat.items():
        if xs:
            out.append(f"Kalshi {h:<9} receive - exchange ts_ms: median {statistics.median(xs) * 1000:.0f} ms, "
                       f"p90 {sorted(xs)[int(len(xs) * .9)] * 1000:.0f} ms  (n={len(xs)})")
    kb = rec.kalshi_brti
    if kb:
        delays = [x[2] for x in kb]
        out.append(f"Kalshi BRTI series: point arrives {statistics.median(delays):.2f} s after its timestamp "
                   f"(median, 1 s polling), min {min(delays):.2f} s")
        diffs = [x[3] - x[1] for x in kb if x[3] is not None]
        if diffs:
            out.append(f"Our BRTI replica 60 s avg - Kalshi's: mean ${statistics.mean(diffs):+.2f}, "
                       f"mean |diff| ${statistics.mean(abs(x) for x in diffs):.2f} (n={len(diffs)})")
    if rec.lat:
        out.append("")
        out.append("FEED DELAY (our receive time - exchange timestamp, median; includes clock offset)")
        for k, xs in sorted(rec.lat.items(), key=lambda kv: statistics.median(kv[1])):
            out.append(f"  {k[0] + ':' + k[1]:<26} {statistics.median(xs):7.1f} ms")
    pairs = [(r["iv_kalshi"], r["rv"]) for r in rec.series if r.get("iv_kalshi") and r.get("rv")]
    if pairs:
        ivs, rvs = [p[0] for p in pairs], [p[1] for p in pairs]
        out.append("")
        out.append(f"VOLATILITY: Kalshi implied (from YES mid) median {statistics.median(ivs):.1f}%  vs  "
                   f"our realized median {statistics.median(rvs):.1f}%  "
                   f"(ratio {statistics.median(i / r for i, r in pairs):.2f}, n={len(pairs)} samples)")
    tab = lead_table(rec)
    if tab:
        out.append("")
        out.append(f"LEAD TABLE ({STEP * 1000:.0f} ms resolution; + = this series moves FIRST, by that many ms)")
        out.append(f"{'series':<24} {'lead over BRTI':>16} {'corr':>6}   {'lead over Kalshi YES':>20} {'corr':>6}")
        for name, vb, vk in tab:
            fb = f"{round(vb[0] * STEP * 1000):+d} ms" if vb else "-"
            cb = f"{vb[1]:.2f}" if vb else ""
            fk = f"{round(vk[0] * STEP * 1000):+d} ms" if vk else "-"
            ck = f"{vk[1]:.2f}" if vk else ""
            out.append(f"{name:<24} {fb:>16} {cb:>6}   {fk:>20} {ck:>6}")
    else:
        out.append("Lead table: not enough data yet (run longer)")
    if rep.calc_ms is not None:
        out.append(f"BRTI replica compute time: {rep.calc_ms:.1f} ms per 200 ms tick")
    return "\n".join(out)


def dashboard(rep, rv, feeds, rec, now, fast=None):
    b = feeds["shared"].current
    lines = []
    det = rep.details
    lines.append(f"BRTI replica  {rep.value:,.2f}   venues {len(det.get('used', []))}/7   "
                 f"depth {det.get('utilized_depth', 0):.1f} BTC   spacing {det.get('spacing', 0):.4f}   "
                 f"cap {det.get('size_cap', 0):.2f}   calc {rep.calc_ms or 0:.1f} ms" if rep.value else
                 f"BRTI replica  -  {det}")
    vol = rv.rv(300, now) or rv.live()
    if vol:
        lines.append(f"BRTI vol      {vol:.1f}% annualized   ±${rep.value * vol / 100 / math.sqrt(YEAR_S):.2f}/s")
        kb = feeds["shared"].current
        iv = implied_vol(rep, kb, now, kb.yes_mid()) if kb else None
        if iv is not None:
            verdict = ("Kalshi prices BTC CALMER than it is" if iv < vol * 0.8 else
                       "Kalshi prices BTC WILDER than it is" if iv > vol * 1.25 else "about the same")
            lines.append(f"VOL CHECK     ours {vol:.1f}%  vs  Kalshi implied {iv:.1f}%   -> {verdict}")
    if rec.kalshi_brti:
        t, v, delay, ours = rec.kalshi_brti[-1]
        lines.append(f"Kalshi BRTI   60s avg {v:,.2f} @ {time.strftime('%X', time.localtime(t))}  "
                     f"(arrived {delay:.2f}s late)   ours {ours:,.2f}  diff ${ours - v:+.2f}" if ours else
                     f"Kalshi BRTI   60s avg {v:,.2f}  (arrived {delay:.2f}s late)")
    if b:
        fair = fair_yes(rep, rv, b, now)
        cs = int(b.close_ts)
        avg_now, n = rep.avg60(int(now))
        lines.append(f"Market        {b.ticker}   strike {b.strike:,.2f}   closes in {b.close_ts - now:,.0f}s")
        lines.append(f"              BRTI {rep.value - b.strike:+,.2f} vs strike   "
                     f"60s avg so far {avg_now:,.2f}" if avg_now else "")
        yb, ya = b.yes_bid(), b.yes_ask()
        lines.append(f"Kalshi YES    bid {yb if yb is not None else '-'}  ask {ya if ya is not None else '-'}   "
                     f"fair (BRTI) {fair:.3f}" if fair is not None else
                     f"Kalshi YES    bid {yb}  ask {ya}")
        if fast is not None and fast.value is not None and rep.value is not None:
            ff = fair_yes(rep, rv, b, now, spot=fast.value)
            lines.append(f"FAST BRTI     {fast.value:,.2f}  ({fast.value - rep.value:+.2f} vs BRTI)   "
                         f"fair (fast) {ff:.3f}" if ff is not None else f"FAST BRTI     {fast.value:,.2f}")
            if ff is not None and yb is not None and ya is not None:
                lines.append(f"EDGE          buy YES {ff - ya:+.3f}   sell YES {yb - ff:+.3f}   (per $1 contract, before fees)")
    for h, f in feeds.items():
        lines.append(f"Kalshi WS {h:<9} {'live' if f.connected else f.last_error or 'connecting'}   "
                     f"msgs {f.msgs}")
    return "\n".join(lines)


async def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--duration", type=float, default=300)
    ap.add_argument("--log", help="JSON-lines log of every Kalshi message, BRTI sample and Kalshi BRTI point")
    ap.add_argument("--interval", type=float, default=0.5)
    ap.add_argument("--quiet", action="store_true")
    ap.add_argument("--lead", nargs="*", default=DEFAULT_LEAD,
                    help="venue:pair books used for the FAST BRTI (default: %(default)s)")
    args = ap.parse_args()

    auth = KalshiAuth()
    rec = Recorder(args.log)
    books, cons = {}, constituents()
    cf = [FEEDS[ex](cons[ex], books) for ex in cons]
    cf_map = {(f.name, p): f for f in cf for p in f.pairs.values()}
    extra = [cls(None, books) for classes in EXTRA_VENUES.values() for cls in classes]
    extra.append(KalshiPerp(None, books, auth))
    extra += [cls(cons[ex], books) for ex in cons for cls in CF_EXTRA_CONNECTIONS.get(ex, [])
              if cls.__name__ != "BullishTrades"]
    lead_keys = [tuple(x.split(":", 1)) for x in args.lead]
    fast = FastBRTI(books, lead_keys)
    rep = BRTIReplica(books, list(cons), cf_map)
    rv = RealizedVol()
    kfeeds = {h: KalshiFeed(auth, h, rec.on_kalshi) for h in ("shared", "dedicated")}
    tasks = [asyncio.create_task(f.run()) for f in cf + extra]
    tasks += [asyncio.create_task(rep.run()),
              asyncio.create_task(sampler(rep, rv, kfeeds["shared"], rec, books, fast)),
              asyncio.create_task(poll_kalshi_brti(rep, rec, kfeeds["shared"]))]
    tasks += [asyncio.create_task(f.run()) for f in kfeeds.values()]
    tty = sys.stdout.isatty()
    start = time.time()
    try:
        while time.time() - start < args.duration:
            await asyncio.sleep(args.interval)
            if not args.quiet:
                frame = dashboard(rep, rv, kfeeds, rec, time.time(), fast)
                if tty:
                    sys.stdout.write("\033[H\033[J" + frame + "\n")
                    sys.stdout.flush()
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.wait(tasks, timeout=3)
        if not args.quiet and not tty:
            print(dashboard(rep, rv, kfeeds, rec, time.time(), fast))
        print(report(rec, rep))
        if rec.f:
            rec.f.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
