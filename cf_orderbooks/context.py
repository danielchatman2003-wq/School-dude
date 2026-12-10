"""Market context for the Kalshi 15-minute BTC scalper - read-only analysis.

Everything here is computed from our own feeds (BRTI replica, every exchange's order
book and trades, Kalshi's 15-minute market order book). Nothing in this module trades.

  candles   1-minute, 5-minute and 15-minute BRTI candles (history bootstrapped from
            Coinbase's public candles, then built live from our BRTI each second)
  1m        body strength, opposing wicks, consecutive candles, momentum slowing
  5m        trend structure: higher highs/higher lows or lower highs/lower lows
  15m       support/resistance (swing highs/lows), breakout or rejection at a level
  agree     does the 1-minute direction agree with the 5-minute trend
  window    price to beat, distance, time left, 60-RTI average in the final minute
  VWAP      volume-weighted price of every exchange's trades since the window opened
  TWAP      time-weighted BRTI since the window opened
  EMA       9 and 21 period EMAs of 1-minute closes
  books     liquidity and bid/ask imbalance across every exchange's order book
  flow      taker buy vs sell (cumulative volume delta) across every exchange, last 60 s
  basis     perpetual vs spot premium
  vol       sigma per second, ATR of 1-minute candles, realized vol, Deribit DVOL
  kalshi    Kalshi L2: depth, imbalance, microprice, spread

Run read-only:  python -m cf_orderbooks.context
"""
from __future__ import annotations

import json
import math
import statistics
import time
import urllib.request
from collections import deque

from . import trades, vol

QTY_IN_USD = {("deribit", "BTC-PERP")}
COINBASE_CANDLES = "https://api.exchange.coinbase.com/products/BTC-USD/candles?granularity={g}"
TF = {"1m": 60, "5m": 300, "15m": 900}


def _ema(values, n):
    if not values:
        return None
    k, e = 2 / (n + 1), values[0]
    for v in values[1:]:
        e = v * k + e * (1 - k)
    return e


class Candles:
    """Candles of one timeframe: completed list + the one forming. Each candle is
    dict(t, o, h, l, c)."""

    def __init__(self, secs, keep=200):
        self.secs, self.done, self.cur = secs, deque(maxlen=keep), None

    def seed(self, rows):
        for t, o, h, l, c in sorted(rows):
            self.done.append({"t": t, "o": o, "h": h, "l": l, "c": c})

    def add(self, ts, price):
        k = int(ts // self.secs) * self.secs
        if self.cur is None or k > self.cur["t"]:
            if self.cur is not None:
                if self.done and self.done[-1]["t"] == self.cur["t"]:
                    self.done[-1] = self.cur        # live data replaces a seeded candle
                else:
                    self.done.append(self.cur)
            if self.done and self.done[-1]["t"] == k:   # seeded candle for this period
                d = self.done.pop()
                self.cur = {"t": k, "o": d["o"], "h": max(d["h"], price), "l": min(d["l"], price), "c": price}
            else:
                self.cur = {"t": k, "o": price, "h": price, "l": price, "c": price}
        else:
            c = self.cur
            c["h"], c["l"], c["c"] = max(c["h"], price), min(c["l"], price), price


def anatomy(c):
    """Body, wicks and where it closed, as shares of the candle's range."""
    rng = c["h"] - c["l"]
    if rng <= 0:
        return {"dir": 0, "body": 0.0, "upper": 0.0, "lower": 0.0, "range": 0.0, "close_pos": 0.5}
    body = abs(c["c"] - c["o"])
    return {"dir": 1 if c["c"] > c["o"] else (-1 if c["c"] < c["o"] else 0),
            "body": body / rng,
            "upper": (c["h"] - max(c["o"], c["c"])) / rng,
            "lower": (min(c["o"], c["c"]) - c["l"]) / rng,
            "range": rng,
            "close_pos": (c["c"] - c["l"]) / rng,   # 1 = closed at the high
            "mid": (c["h"] + c["l"]) / 2}


def structure(cs):
    """+1 higher highs and higher lows, -1 lower highs and lower lows, 0 neither."""
    if len(cs) < 2:
        return 0
    hh = all(cs[i]["h"] > cs[i - 1]["h"] for i in range(1, len(cs)))
    hl = all(cs[i]["l"] > cs[i - 1]["l"] for i in range(1, len(cs)))
    lh = all(cs[i]["h"] < cs[i - 1]["h"] for i in range(1, len(cs)))
    ll = all(cs[i]["l"] < cs[i - 1]["l"] for i in range(1, len(cs)))
    return 1 if hh and hl else (-1 if lh and ll else 0)


def swing_levels(cs, k=2):
    """Swing highs (resistance) and swing lows (support): a candle whose high (low) is
    the highest (lowest) of the k candles on each side."""
    highs, lows = [], []
    for i in range(k, len(cs) - k):
        win = cs[i - k:i + k + 1]
        if cs[i]["h"] == max(x["h"] for x in win):
            highs.append(cs[i]["h"])
        if cs[i]["l"] == min(x["l"] for x in win):
            lows.append(cs[i]["l"])
    return highs, lows


class MarketContext:
    def __init__(self, books, rep=None, sigma=None):
        self.books, self.rep, self.sigma = books, rep, sigma
        self.candles = {name: Candles(secs) for name, secs in TF.items()}
        self.window_open = None
        self.vwap_num = self.vwap_den = 0.0
        self.twap = deque()            # (ts, BRTI) since the window opened
        self.seeded = False
        self.premium = {}              # per book: EMA of (its mid - BRTI); USDT/perp books sit ~$25 off
        trades.SINK = self._on_trade

    # ------------------------------------------------------------------ inputs
    def seed_history(self):
        """Past candles from Coinbase (the biggest CF exchange; tracks BRTI to a few $)."""
        for name, secs in TF.items():
            try:
                req = urllib.request.Request(COINBASE_CANDLES.format(g=secs), headers={"User-Agent": "cf-orderbooks"})
                with urllib.request.urlopen(req, timeout=10) as r:
                    rows = json.loads(r.read())
                # Coinbase: [time, low, high, open, close, volume], newest first; drop the forming one
                now_k = int(time.time() // secs) * secs
                self.candles[name].seed([(t, o, h, l, c) for t, l, h, o, c, _ in rows if t < now_k])
            except Exception as e:  # noqa: BLE001 - context still builds live without history
                print(f"candle history {name} unavailable: {e!r}", flush=True)
        self.seeded = True

    def _on_trade(self, rec):
        key = (rec["exchange"], rec["pair"])
        if key in QTY_IN_USD or rec.get("block_trade") or not rec["pair"].startswith("BTC"):
            return
        if "EUR" in rec["pair"]:
            return
        if self.window_open is not None and rec["recv_ts"] >= self.window_open:
            # each exchange's trades put on the BRTI scale (its usual premium removed)
            self.vwap_num += (rec["price"] - self.premium.get(key, 0.0)) * rec["qty"]
            self.vwap_den += rec["qty"]

    def tick(self, now, brti, window_open=None):
        """Call every second with our BRTI."""
        if brti is None:
            return
        for c in self.candles.values():
            c.add(now, brti)
        for k, bk in self.books.items():
            if now - bk.last_ts < 5 and bk.best_bid() and bk.best_ask() and "EUR" not in k[1]:
                m = (bk.best_bid() + bk.best_ask()) / 2 - brti
                self.premium[k] = m if k not in self.premium else self.premium[k] * 0.97 + m * 0.03
        if window_open is not None and window_open != self.window_open:
            self.window_open = window_open
            self.vwap_num = self.vwap_den = 0.0
            self.twap.clear()
        self.twap.append((now, brti))

    # ------------------------------------------------------------------ analysis
    def one_minute(self):
        c = list(self.candles["1m"].done)[-6:]
        if len(c) < 4:
            return {"ok": False}
        a = [anatomy(x) for x in c]
        last = a[-1]
        run, d = 0, last["dir"]
        for x in reversed(a):
            if x["dir"] == d and d != 0:
                run += 1
            else:
                break
        bodies = [x["body"] * x["range"] for x in a[-3:]]
        slowing = d != 0 and all(a[-i]["dir"] == d for i in (1, 2, 3)) and bodies[2] < bodies[1] < bodies[0]
        opposing = (last["upper"] if d > 0 else last["lower"]) if d else 0.0
        return {"ok": True, "dir": d, "body": last["body"], "strong": last["body"] >= 0.6 and opposing <= 0.2,
                "opposing_wick": opposing, "long_opposing_wick": opposing >= 0.4,
                "consecutive": run, "slowing": slowing, "close_pos": last["close_pos"],
                "structure": structure(c[-3:]), "last": c[-1], "forming": self.candles["1m"].cur}

    def five_minute(self):
        c = list(self.candles["5m"].done)[-4:]
        if len(c) < 3:
            return {"ok": False}
        # trend: the last two completed 5m candles made higher highs and lows (or lower), or
        # the 5m candle now forming has broken the previous candle's high (or low)
        s = structure(c[-2:])
        cur = self.candles["5m"].cur
        if s == 0 and cur:
            if cur["h"] > c[-1]["h"] and cur["l"] >= c[-1]["l"]:
                s = 1
            elif cur["l"] < c[-1]["l"] and cur["h"] <= c[-1]["h"]:
                s = -1
        a = anatomy(c[-1])
        return {"ok": True, "trend": s, "last_dir": a["dir"], "last_body": a["body"],
                "label": {1: "uptrend (HH/HL)", -1: "downtrend (LH/LL)", 0: "range / no clear trend"}[s]}

    def fifteen_minute(self, price):
        c = list(self.candles["15m"].done)[-32:]
        if len(c) < 8 or price is None:
            return {"ok": False}
        highs, lows = swing_levels(c)
        res = min((h for h in highs if h > price), default=None)
        sup = max((l for l in lows if l < price), default=None)
        last = c[-1]
        broke_up = [h for h in highs if last["o"] < h < last["c"] or (self.candles["15m"].cur and
                    self.candles["15m"].cur["o"] < h < price)]
        broke_dn = [l for l in lows if last["o"] > l > last["c"] or (self.candles["15m"].cur and
                    self.candles["15m"].cur["o"] > l > price)]
        rejected = []
        for h in highs:
            if last["h"] > h > last["c"]:
                rejected.append(("resistance", h))
        for l in lows:
            if last["l"] < l < last["c"]:
                rejected.append(("support", l))
        return {"ok": True, "trend": structure(c[-3:]), "resistance": res, "support": sup,
                "to_res": (res - price) if res else None, "to_sup": (price - sup) if sup else None,
                "breakout": "up" if broke_up else ("down" if broke_dn else None), "rejection": rejected[:2]}

    def emas(self):
        closes = [x["c"] for x in list(self.candles["1m"].done)[-60:]]
        if self.candles["1m"].cur:
            closes.append(self.candles["1m"].cur["c"])
        if len(closes) < 22:
            return {"ok": False}
        e9, e21 = _ema(closes, 9), _ema(closes, 21)
        e9p, e21p = _ema(closes[:-1], 9), _ema(closes[:-1], 21)
        return {"ok": True, "ema9": e9, "ema21": e21, "trend": 1 if e9 > e21 else -1,
                "slope9": e9 - e9p, "cross": (e9 > e21) != (e9p > e21p)}

    def vwap_twap(self):
        v = self.vwap_num / self.vwap_den if self.vwap_den else None
        tw = None
        if len(self.twap) > 1:
            pts = list(self.twap)
            tot = sum(p * (pts[i + 1][0] - t) for i, (t, p) in enumerate(pts[:-1]))
            span = pts[-1][0] - pts[0][0]
            tw = tot / span if span > 0 else pts[-1][1]
        return {"vwap": v, "twap": tw, "volume_btc": self.vwap_den}

    def liquidity(self, price, bands=(0.0005, 0.002)):
        """Depth (BTC) within +/- band of each exchange's OWN mid price on every exchange;
        imbalance = (bid - ask) / (bid + ask)."""
        out, tot = {}, {b: [0.0, 0.0] for b in bands}
        now = time.time()
        for k, bk in self.books.items():
            if now - bk.last_ts > 5 or price is None or "EUR" in k[1]:
                continue
            conv = (lambda q, p: q / p) if k in QTY_IN_USD else (lambda q, p: q)
            if not (bk.best_bid() and bk.best_ask()):
                continue
            price = (bk.best_bid() + bk.best_ask()) / 2
            row = {}
            for b in bands:
                lo, hi = price * (1 - b), price * (1 + b)
                bid = sum(conv(bk.bids[p], p) for p in bk.bids.irange(lo, price * 1.01))
                ask = sum(conv(bk.asks[p], p) for p in bk.asks.irange(price * 0.99, hi))
                row[b] = (bid, ask)
                tot[b][0] += bid
                tot[b][1] += ask
            out[k] = row
        imb = {b: (v[0] - v[1]) / (v[0] + v[1]) if v[0] + v[1] else 0.0 for b, v in tot.items()}
        return {"per_exchange": out, "total": tot, "imbalance": imb}

    def flow(self, now):
        buy = sell = 0.0
        for k, st in trades.TRADES.items():
            if k in QTY_IN_USD or "EUR" in k[1]:
                continue
            _, b, s = st.rolling(now)
            buy, sell = buy + b, sell + s
        return {"buy_btc": buy, "sell_btc": sell, "cvd_btc": buy - sell,
                "buy_share": buy / (buy + sell) if buy + sell else None}

    def basis(self):
        def mid(k):
            bk = self.books.get(k)
            if bk and bk.best_bid() and bk.best_ask():
                return (bk.best_bid() + bk.best_ask()) / 2
            return None
        pairs = [(("binance", "BTCUSDT-PERP"), ("binance", "BTC/USDT")), (("bybit", "BTCUSDT-PERP"), ("bybit", "BTC/USDT")),
                 (("okx", "BTCUSDT-PERP"), ("okx", "BTC/USDT"))]
        vals = [mid(p) - mid(s) for p, s in pairs if mid(p) and mid(s)]
        return {"perp_premium": statistics.mean(vals) if vals else None}

    def volatility(self):
        c = list(self.candles["1m"].done)[-15:]
        trs = [max(c[i]["h"], c[i - 1]["c"]) - min(c[i]["l"], c[i - 1]["c"]) for i in range(1, len(c))]
        rets = [math.log(c[i]["c"] / c[i - 1]["c"]) for i in range(1, len(c)) if c[i - 1]["c"]]
        rv = statistics.pstdev(rets) * math.sqrt(525600) * 100 if len(rets) > 3 else None
        dvol = vol.IMPLIED.get("DVOL")
        return {"sigma1s": self.sigma.value if self.sigma else None, "atr_1m": statistics.mean(trs) if trs else None,
                "rv_15m_pct": rv, "dvol_pct": dvol[0] if dvol else None}

    @staticmethod
    def kalshi(b, levels=5):
        """Kalshi 15-min market L2: YES bids and asks (asks from NO bids), depth, imbalance, microprice."""
        if b is None or not b.yes or not b.no:
            return {"ok": False}
        bids = list(reversed(b.yes.items()))[:levels]
        asks = [(round(1 - p, 4), q) for p, q in list(reversed(b.no.items()))[:levels]]
        bd, ad = sum(q for _, q in bids), sum(q for _, q in asks)
        (bb, bq), (ba, aq) = bids[0], asks[0]
        return {"ok": True, "bid": bb, "ask": ba, "spread": ba - bb, "bid_depth": bd, "ask_depth": ad,
                "imbalance": (bd - ad) / (bd + ad) if bd + ad else 0.0,
                "microprice": (bb * aq + ba * bq) / (aq + bq) if aq + bq else (bb + ba) / 2,
                "bids": bids, "asks": asks}

    def window(self, now, price, b, rep=None):
        if b is None or b.strike is None or price is None:
            return {"ok": False}
        left = b.close_ts - now
        out = {"ok": True, "strike": b.strike, "distance": price - b.strike, "left": left}
        if rep is not None and left <= 60:
            close = int(b.close_ts)
            locked = [rep.per_second[s] for s in range(close - 59, int(now) + 1) if s in rep.per_second]
            out["locked"] = len(locked)
            out["locked_avg"] = sum(locked) / len(locked) if locked else None
        return out

    # ------------------------------------------------------------------ view
    def snapshot(self, now, price, b=None):
        return {"1m": self.one_minute(), "5m": self.five_minute(), "15m": self.fifteen_minute(price),
                "ema": self.emas(), "vt": self.vwap_twap(), "liq": self.liquidity(price), "flow": self.flow(now),
                "basis": self.basis(), "vol": self.volatility(), "kalshi": self.kalshi(b),
                "window": self.window(now, price, b, self.rep)}

    def render(self, now, price, b=None):
        s = self.snapshot(now, price, b)
        L = []
        f = lambda v, n=2: "-" if v is None else f"{v:,.{n}f}"
        w = s["window"]
        if w["ok"]:
            L.append(f"WINDOW   price to beat {w['strike']:,.2f}  BRTI {price:,.2f}  distance {w['distance']:+.2f}"
                     f"  left {w['left']:.0f}s" + (f"  locked {w['locked']}/60 avg {f(w['locked_avg'])}" if "locked" in w else ""))
        m1 = s["1m"]
        if m1["ok"]:
            L.append(f"1m       last {'BULL' if m1['dir'] > 0 else 'BEAR' if m1['dir'] < 0 else 'DOJI'}"
                     f" body {m1['body']:.0%} {'STRONG' if m1['strong'] else 'weak'}  opposing wick {m1['opposing_wick']:.0%}"
                     f"{' LONG' if m1['long_opposing_wick'] else ''}  consecutive {m1['consecutive']}"
                     f"  {'MOMENTUM SLOWING' if m1['slowing'] else 'momentum ok'}"
                     f"  structure {['LH/LL', 'none', 'HH/HL'][m1['structure'] + 1]}")
        m5 = s["5m"]
        if m5["ok"]:
            agree = m1["ok"] and m1["dir"] != 0 and m1["dir"] == m5["trend"]
            L.append(f"5m       {m5['label']}   1m agrees with 5m: {'YES' if agree else 'no'}")
        m15 = s["15m"]
        if m15["ok"]:
            L.append(f"15m      trend {['down', 'range', 'up'][m15['trend'] + 1]}  resistance {f(m15['resistance'])}"
                     f" ({f(m15['to_res'])} away)  support {f(m15['support'])} ({f(m15['to_sup'])} away)"
                     f"  breakout {m15['breakout'] or '-'}  rejection {m15['rejection'] or '-'}")
        e = s["ema"]
        vt = s["vt"]
        L.append(f"AVERAGES VWAP {f(vt['vwap'])} (BRTI {f(price - vt['vwap']) if vt['vwap'] and price else '-'} vs it,"
                 f" {vt['volume_btc']:.1f} BTC)  TWAP {f(vt['twap'])}"
                 + (f"  EMA9 {e['ema9']:,.2f} EMA21 {e['ema21']:,.2f} ({'bull' if e['trend'] > 0 else 'bear'}"
                    f"{', CROSS' if e['cross'] else ''})" if e["ok"] else "  EMA -"))
        lq = s["liq"]
        tot = lq["total"]
        L.append("BOOKS    " + "  ".join(f"+/-{b * 100:.2f}%: bid {v[0]:,.1f} / ask {v[1]:,.1f} BTC imbalance {lq['imbalance'][b]:+.2f}"
                                          for b, v in tot.items()) + f"  ({len(lq['per_exchange'])} exchanges)")
        fl = s["flow"]
        L.append(f"FLOW     60s taker buy {fl['buy_btc']:.2f} / sell {fl['sell_btc']:.2f} BTC  CVD {fl['cvd_btc']:+.2f} BTC"
                 f"  buy share {f(fl['buy_share'] and fl['buy_share'] * 100, 0)}%"
                 f"   perp premium {f(s['basis']['perp_premium'])}")
        v = s["vol"]
        L.append(f"VOL      sigma1s ${f(v['sigma1s'])}  ATR(1m) ${f(v['atr_1m'])}  realized 15m {f(v['rv_15m_pct'], 1)}%"
                 f"  DVOL {f(v['dvol_pct'], 1)}%")
        k = s["kalshi"]
        if k["ok"]:
            L.append(f"KALSHI   {k['bid']:.3f}/{k['ask']:.3f} spread {k['spread'] * 100:.1f}c  depth5 bid {k['bid_depth']:,.0f}"
                     f" / ask {k['ask_depth']:,.0f}  imbalance {k['imbalance']:+.2f}  microprice {k['microprice']:.3f}")
        return "\n".join(L)


def main():
    import argparse
    import asyncio
    from . import mm
    ap = argparse.ArgumentParser(description="Read-only market context (no trading)")
    ap.add_argument("--duration", type=float, default=600)
    ap.add_argument("--every", type=float, default=5)
    a = ap.parse_args()

    async def run():
        auth = mm.KalshiAuth()
        books, cons = {}, mm.constituents()
        cf = [mm.FEEDS[ex](cons[ex], books) for ex in cons]
        feeds = list(cf) + [cls(cons[ex], books) for ex in cons for cls in mm.CF_EXTRA_CONNECTIONS.get(ex, [])]
        feeds += [cls(None, books) for classes in mm.EXTRA_VENUES.values() for cls in classes]
        feeds.append(mm.KalshiPerp(None, books, auth))
        cf_map = {(f.name, p): f for f in cf for p in f.pairs.values()}
        rep = mm.BRTIReplica(books, list(cons), cf_map)
        sigma = mm.Sigma1s()
        kfeed = mm.KalshiFeed(auth, "shared", None)
        ctx = MarketContext(books, rep, sigma)
        await asyncio.to_thread(ctx.seed_history)
        tasks = [asyncio.create_task(f.run()) for f in feeds]
        tasks += [asyncio.create_task(rep.run()), asyncio.create_task(kfeed.run())]
        t0, last_print = time.time(), 0
        while time.time() - t0 < a.duration:
            await asyncio.sleep(1 - time.time() % 1)
            now = time.time()
            b = kfeed.current
            if rep.value is not None:
                sigma.update(rep.value)
                ctx.tick(now, rep.value, (b.close_ts - 900) if b else None)
            if now - last_print >= a.every and now - t0 > 15:
                last_print = now
                print(f"\n=== {time.strftime('%H:%M:%S', time.gmtime(now))} UTC  {b.ticker if b else '-'}", flush=True)
                print(ctx.render(now, rep.value, b), flush=True)
        for t in tasks:
            t.cancel()

    asyncio.run(run())


if __name__ == "__main__":
    main()
