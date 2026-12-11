"""Backtest momentum scalping on Kalshi's 15-minute BTC market, using Kalshi's
own trade history (every trade, millisecond timestamps) and BTC trade history
from Coinbase and Binance.

    python -m cf_orderbooks.backtest fetch --hours 24 --data DIR   # download once (cached)
    python -m cf_orderbooks.backtest run --data DIR                # simulate

Kalshi keeps no historical order book, so prices come from trades:
  * a trade where the taker BOUGHT yes happened at the ask; where the taker
    SOLD yes (bought no), at the bid
  * our taker BUY fills at the first ask-side trade after signal + latency
    (what a real order would have met); our taker SELL at the first bid-side trade
  * our resting take-profit fills only when a later trade prints THROUGH it
    (strictly better than our price) in the conservative case, or AT it in the
    optimistic case; both are reported
  * taker fees use Kalshi's formula; makers pay nothing
Momentum: Coinbase and Binance both moved the same way by enough over 3 s, and
the 10 s move agrees (building, not a blip).
"""

import argparse
import bisect
import json
import math
import os
import statistics
import sys
import time
import urllib.request
from datetime import datetime, timezone

KALSHI = ""   # Rest() already adds /trade-api/v2


def iso(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


def http_json(url, tries=6):
    for i in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "kalshi-backtest"})
            return json.loads(urllib.request.urlopen(req, timeout=30).read())
        except urllib.error.HTTPError as e:
            if e.code in (429, 500, 502, 503, 504):
                time.sleep(1 + i)
                continue
            raise
        except OSError:
            time.sleep(1 + i)
    raise RuntimeError(f"giving up on {url}")


# ------------------------------------------------------------------ fetch
def fetch(a):
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    from cf_orderbooks.kalshi import KalshiAuth
    from cf_orderbooks.mm import Rest
    rest = Rest(KalshiAuth())
    os.makedirs(a.data, exist_ok=True)

    def kget(path, q):
        while True:
            st, d, _ = rest.call("GET", path, None, "?" + q)
            if st == 429:
                time.sleep(0.5)
                continue
            if st != 200:
                raise RuntimeError(f"{path} {st} {d}")
            time.sleep(0.07)                 # stay under the Basic read budget
            return d

    # settled windows
    since = time.time() - a.hours * 3600
    mk, cur = [], ""
    while True:
        d = kget(f"{KALSHI}/markets", "series_ticker=KXBTC15M&status=settled&limit=200" + (f"&cursor={cur}" if cur else ""))
        for m in d["markets"]:
            if iso(m["open_time"]) >= since:
                mk.append({"ticker": m["ticker"], "open": iso(m["open_time"]), "close": iso(m["close_time"]),
                           "strike": m.get("floor_strike"), "result": m.get("result")})
        cur = d.get("cursor")
        if not cur or not d["markets"] or iso(d["markets"][-1]["open_time"]) < since:
            break
    mk.sort(key=lambda m: m["open"])
    json.dump(mk, open(f"{a.data}/markets.json", "w"))
    print(f"{len(mk)} settled windows", flush=True)

    # Kalshi trades per window
    for i, m in enumerate(mk):
        fn = f"{a.data}/k_{m['ticker']}.json"
        if os.path.exists(fn):
            continue
        out, cur = [], ""
        while True:
            d = kget(f"{KALSHI}/markets/trades", f"ticker={m['ticker']}&limit=1000" + (f"&cursor={cur}" if cur else ""))
            for t in d["trades"]:
                if t.get("is_block_trade"):
                    continue
                out.append((iso(t["created_time"]), float(t["yes_price_dollars"]),
                            1 if t["taker_side"] == "yes" else -1, float(t["count_fp"])))
            cur = d.get("cursor")
            if not cur or not d["trades"]:
                break
        out.sort()
        json.dump(out, open(fn, "w"))
        print(f"  kalshi {i + 1}/{len(mk)} {m['ticker']}: {len(out)} trades", flush=True)

    t_lo, t_hi = mk[0]["open"] - 120, mk[-1]["close"] + 5
    # Coinbase trades (newest first, page backwards with after=<trade_id>)
    fn = f"{a.data}/coinbase.json"
    if not os.path.exists(fn):
        out, after = [], None
        while True:
            x = http_json("https://api.exchange.coinbase.com/products/BTC-USD/trades?limit=1000"
                          + (f"&after={after}" if after else ""))
            if not x:
                break
            out += [(iso(t["time"]), float(t["price"])) for t in x]
            after = x[-1]["trade_id"]
            if iso(x[-1]["time"]) < t_lo:
                break
            time.sleep(0.12)
            if len(out) % 50000 < 1000:
                print(f"  coinbase back to {x[-1]['time']}", flush=True)
        out = sorted(p for p in out if t_lo <= p[0] <= t_hi)
        json.dump(out, open(fn, "w"))
        print(f"coinbase {len(out)} trades", flush=True)
    # Binance aggregated trades (forward by time)
    fn = f"{a.data}/binance.json"
    if not os.path.exists(fn):
        out, start = [], int(t_lo * 1000)
        while start < t_hi * 1000:
            y = http_json(f"https://data-api.binance.vision/api/v3/aggTrades?symbol=BTCUSDT&limit=1000&startTime={start}"
                          f"&endTime={min(int(t_hi * 1000), start + 3_600_000)}")
            if not y:
                start += 3_600_000
                continue
            out += [(t["T"] / 1000, float(t["p"])) for t in y]
            start = y[-1]["T"] + 1
            time.sleep(0.05)
            if len(out) % 100000 < 1000:
                print(f"  binance up to {datetime.fromtimestamp(start / 1000, timezone.utc):%H:%M}", flush=True)
        json.dump(out, open(fn, "w"))
        print(f"binance {len(out)} trades", flush=True)


# ------------------------------------------------------------------ simulate
def taker_fee(p):
    return math.ceil(0.07 * p * (1 - p) * 100 - 1e-9) / 100


class Series:
    """last-trade price at any time."""

    def __init__(self, pts):
        self.t = [p[0] for p in pts]
        self.p = [p[1] for p in pts]

    def at(self, t):
        i = bisect.bisect_right(self.t, t) - 1
        return self.p[i] if i >= 0 else None


def run(a):
    mk = json.load(open(f"{a.data}/markets.json"))
    cb = Series(json.load(open(f"{a.data}/coinbase.json")))
    bfn = f"{a.data}/binance.json"
    bn = Series(json.load(open(bfn))) if os.path.exists(bfn) else None
    if bn is None:
        print("(no Binance data: momentum from Coinbase alone)")
    lat = a.latency
    variants = {
        "A take 2c": dict(tp=0.02, stop=0.03, trail=None),
        "A take 1c": dict(tp=0.01, stop=0.03, trail=None),
        "B ride   ": dict(tp=None, stop=0.05, trail=0.04),
    }
    res = {(v, mode): [] for v in variants for mode in ("conservative", "optimistic")}
    nsig = 0
    HORIZONS = (0.5, 1, 2, 5, 10, 30, 60, 120)
    mark = {h: [] for h in HORIZONS}
    fees = []
    for m in mk:
        fn = f"{a.data}/k_{m['ticker']}.json"
        if not os.path.exists(fn):
            continue
        kt = json.load(open(fn))
        if len(kt) < 50:
            continue
        kts = [x[0] for x in kt]

        def first_print(t0, side, t_max):
            """first Kalshi trade at/after t0 on this side (+1 ask / -1 bid)."""
            i = bisect.bisect_left(kts, t0)
            while i < len(kt) and kt[i][0] <= t_max:
                if kt[i][2] == side:
                    return kt[i]
                i += 1
            return None

        # sigma of 1 s Coinbase changes over the window so far (rolling, causal)
        t = m["open"] + 30
        last_sig = -99
        hist = []
        busy_until = {k: 0 for k in res}
        next_hist = t
        if a.event:   # check at the exact moment of every Coinbase trade
            lo, hi = bisect.bisect_left(cb.t, t), bisect.bisect_left(cb.t, m["close"] - a.min_left)
            times = iter(cb.t[lo:hi])
        else:         # check every 0.25 s
            times = iter([t + 0.25 * i for i in range(int((m["close"] - a.min_left - t) / 0.25))])
        for t in times:
            c, c3, c10 = cb.at(t), cb.at(t - 3), cb.at(t - 10)
            b, b3 = (bn.at(t), bn.at(t - 3)) if bn else (0.0, 0.0)
            if t >= next_hist:
                next_hist = t + 1
                prev = cb.at(t - 1)
                if None not in (c, prev):
                    hist.append(c - prev)
                    hist = hist[-300:]
            if len(hist) >= 20 and None not in (c, c3, c10, b, b3):
                sig = max(1.0, statistics.pstdev(hist))
                need = max(a.min_move, a.k * sig * math.sqrt(3))
                m3, m10, mb = c - c3, c - c10, b - b3
                d = 1 if m3 > 0 else -1
                if bn is None:
                    mb = d * need
                if (abs(m3) >= need and m10 * d >= 0.8 * abs(m3) and mb * d >= 0.5 * need
                        and t - last_sig > 1):
                    last_sig = t
                    nsig += 1
                    e = first_print(t + lat, d, t + lat + 1.0)
                    if e and a.lo <= e[1] <= a.hi:
                        fees.append(taker_fee(e[1]))
                        for h in HORIZONS:
                            x = first_print(e[0] + h, -d, e[0] + h + 5)
                            if x and x[0] < m["close"]:
                                mark[h].append(d * (x[1] - e[1]))
                    for (vn, mode), lst in res.items():
                        if t < busy_until[(vn, mode)]:
                            continue
                        r = simulate(kt, kts, first_print, t, d, lat, variants[vn], mode, cb, sig, a, m)
                        if r:
                            lst.append(r)
                            busy_until[(vn, mode)] = r["t_out"] + a.cooldown
    print(f"\n{len(mk)} windows, {nsig} momentum signals, latency {lat * 1000:.0f} ms")
    if fees:
        print(f"after a signal: buy at Kalshi's price, then sell at Kalshi's price h seconds later "
              f"(average, cents per contract; entry fee averages {statistics.mean(fees) * 100:.2f}c, exit fee similar):")
        for h in HORIZONS:
            v = mark[h]
            if v:
                print(f"   h={h:>5}s  n={len(v):5d}  gross {statistics.mean(v) * 100:+6.2f}c  "
                      f"positive {sum(1 for x in v if x > 0) / len(v):4.0%}  "
                      f"net after both fees {(statistics.mean(v) - 2 * statistics.mean(fees)) * 100:+6.2f}c")
    for (vn, mode), lst in sorted(res.items()):
        if not lst:
            print(f"{vn} [{mode:<12}] no trades")
            continue
        pn = [r["net"] for r in lst]
        w = sum(1 for x in pn if x > 0)
        why = {}
        for r in lst:
            why[r["why"]] = why.get(r["why"], 0) + 1
        print(f"{vn} [{mode:<12}] {len(pn):4d} trades  win {w / len(pn):4.0%}  total {sum(pn) * 100:+8.1f}c  "
              f"avg {statistics.mean(pn) * 100:+5.2f}c/trade  | exits {why}")


def simulate(kt, kts, first_print, t, d, lat, v, mode, cb, sig, a, m):
    # entry: taker at the first print on our side after the order would land
    e = first_print(t + lat, d, t + lat + 1.0)
    if e is None:
        return None
    entry, t_in = e[1], e[0]
    if not (a.lo <= entry <= a.hi):
        return None
    fee_in = taker_fee(entry)
    peak = cb.at(t_in)
    best = entry
    i = bisect.bisect_right(kts, t_in)
    while i < len(kt):
        tt, px, side, _ = kt[i]
        i += 1
        if tt > m["close"] - 20:
            x = first_print(tt, -d, m["close"])
            return out(entry, x[1] if x else px, d, fee_in, True, "window end", t_in, tt)
        # take profit: someone traded through (or at) our resting level
        if v["tp"] is not None:
            tgt = round(entry + d * v["tp"], 4)
            hit = (side == d and (d * (px - tgt) > 0 or (mode == "optimistic" and abs(px - tgt) < 1e-9)))
            if hit:
                return out(entry, tgt, d, fee_in, False, "take profit", t_in, tt)
        # exit price available now: prints on the other side
        if side == -d:
            best = max(best, px) if d > 0 else min(best, px)
            if d * (px - entry) <= -v["stop"]:
                x = first_print(tt + lat, -d, tt + lat + 2)
                return out(entry, x[1] if x else px, d, fee_in, True, "stop", t_in, tt)
            if v["trail"] is not None and d * (best - px) >= v["trail"]:
                x = first_print(tt + lat, -d, tt + lat + 2)
                return out(entry, x[1] if x else px, d, fee_in, True, "trailing", t_in, tt)
        p = cb.at(tt)
        if p is not None:
            peak = max(peak, p) if d > 0 else min(peak, p)
            if d * (peak - p) >= a.rev_k * sig * math.sqrt(3) and tt - t_in > 1:
                x = first_print(tt + lat, -d, tt + lat + 2)
                if x:
                    return out(entry, x[1], d, fee_in, True, "momentum broke", t_in, tt)
    return None


def out(entry, px, d, fee_in, taker, why, t_in, t_out):
    gross = d * (px - entry)
    net = gross - fee_in - (taker_fee(px) if taker else 0)
    return {"net": net, "gross": gross, "why": why, "t_in": t_in, "t_out": t_out}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cmd", choices=["fetch", "run"])
    ap.add_argument("--data", required=True)
    ap.add_argument("--hours", type=float, default=24)
    ap.add_argument("--latency", type=float, default=0.04)
    ap.add_argument("--k", type=float, default=2.5)
    ap.add_argument("--min-move", type=float, default=10.0)
    ap.add_argument("--min-left", type=float, default=90)
    ap.add_argument("--lo", type=float, default=0.10)
    ap.add_argument("--hi", type=float, default=0.90)
    ap.add_argument("--rev-k", type=float, default=2.0)
    ap.add_argument("--cooldown", type=float, default=2.0)
    ap.add_argument("--event", action="store_true", help="check at every Coinbase trade, not every 0.25 s")
    a = ap.parse_args()
    fetch(a) if a.cmd == "fetch" else run(a)


if __name__ == "__main__":
    main()
