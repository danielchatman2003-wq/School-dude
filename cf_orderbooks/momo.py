"""Momentum scalper for Kalshi's 15-minute BTC market. PAPER ONLY: this file
contains no order-sending code at all. It reads live data and simulates fills
against Kalshi's real order book, so a strategy can be judged before any money.

    python -m cf_orderbooks.momo --duration 3600 --log momo.jsonl

Direction comes from momentum on the fast exchanges (the venues that move
before Kalshi), not from the BRTI or the side of the strike:
  * the consensus BTC price (median of fast-venue moves) moved hard one way
    over the last 3 s, and the 10 s move agrees (momentum is building, not a blip)
  * most fast venues moved the same way
  * enough time left in the window, Kalshi spread tight, price not in the tails

Three ways of trading the same signal run side by side, each with its own
position and P&L, so the data decides which one works:
  A  take   : buy at Kalshi's ask, rest a take-profit 2c above, 3c stop
  B  ride   : buy at Kalshi's ask, no target, trailing stop 4c below the best
              price since entry, out when momentum breaks
  C  maker  : rest a buy at Kalshi's bid (no fee); cancelled after 3 s unfilled;
              then take-profit 1c above, 3c stop
Down moves trade the other side (sell YES = buy NO) the same way.
Fills: taker orders fill at the book as it is LATENCY seconds after the signal
(what our order would actually meet); resting orders fill only once Kalshi's
book trades through them. Taker fees use Kalshi's formula; makers pay none.
"""

import argparse
import asyncio
import json
import math
import statistics
import time
from collections import deque

from .constituents import constituents
from .feeds import CF_EXTRA_CONNECTIONS, FEEDS
from .feeds_extra import EXTRA_VENUES as _EV
from .kalshi import KalshiAuth, KalshiFeed, perp_venues

EXTRA_VENUES = {**_EV, **perp_venues()}
SLOW = {"hyperliquid", "bullish"}          # >150 ms late: too slow to lead anything


def taker_fee(p):
    return math.ceil(0.07 * p * (1 - p) * 100 - 1e-9) / 100


class Variant:
    def __init__(self, name, entry, tp, stop, trail=None, ride=False):
        self.name, self.entry_mode, self.tp, self.stop, self.trail, self.ride = name, entry, tp, stop, trail, ride
        self.pos = 0                 # +1 long YES, -1 short YES, 0 flat
        self.entry = None
        self.best = None             # best exit price seen since entry (for trailing)
        self.pending = None          # resting maker entry: (side, price, expires)
        self.t_in = None
        self.peak = None             # consensus price extreme since entry
        self.trades = []             # P&L per closed trade, dollars per contract
        self.cool = 0.0
        self.busy = False            # a taker entry is on its way
        self.fee_in = 0.0

    def pnl(self):
        return sum(self.trades)


class Momo:
    def __init__(self, a):
        self.a = a
        self.books = {}
        self.hist = deque(maxlen=int(400 / a.tick))      # (t, {venue: mid})
        self.cons = deque(maxlen=int(400 / a.tick))      # (t, consensus price index)
        self.k = None
        self.log = open(a.log, "a", buffering=1) if a.log else None
        self.v = [
            Variant("A take ", "taker", tp=0.02, stop=0.03),
            Variant("B ride ", "taker", tp=None, stop=0.05, trail=0.04, ride=True),
            Variant("C maker", "maker", tp=0.01, stop=0.03),
        ]
        self.last_signal = 0
        self.signals = 0

    # ---------------------------------------------------------------- data
    def sample(self, now):
        mids = {}
        for (ex, pair), b in self.books.items():
            if ex in SLOW or not b.bids or not b.asks or now - b.last_ts > 2:
                continue
            mids[f"{ex}:{pair}"] = (b.best_bid() + b.best_ask()) / 2
        self.hist.append((now, mids))
        # consensus index: chain the median per-venue change onto the last value
        if self.cons and len(self.hist) > 1:
            prev = self.hist[-2][1]
            ch = [mids[k] - prev[k] for k in mids if k in prev]
            self.cons.append((now, self.cons[-1][1] + (statistics.median(ch) if ch else 0)))
        elif mids:
            self.cons.append((now, statistics.median(mids.values())))

    def ago(self, secs):
        n = int(round(secs / self.a.tick))
        return self.cons[-1 - n] if len(self.cons) > n else None

    def sigma1s(self):
        """std of 1 s consensus changes over the last ~5 min (floor $1)."""
        step = int(round(1 / self.a.tick))
        pts = [p for _, p in list(self.cons)[::-step]]
        d = [a - b for a, b in zip(pts, pts[1:])]
        return max(1.0, statistics.pstdev(d)) if len(d) >= 20 else None

    # ---------------------------------------------------------------- signal
    def signal(self, now):
        a = self.a
        c3, c10 = self.ago(3), self.ago(10)
        sig = self.sigma1s()
        if not c3 or not c10 or sig is None:
            return 0, "warming up"
        p = self.cons[-1][1]
        m3, m10 = p - c3[1], p - c10[1]
        need = max(a.min_move, a.k * sig * math.sqrt(3))
        d = 1 if m3 > 0 else -1
        # venue agreement over 3 s
        n3 = int(round(3 / a.tick))
        then = self.hist[-1 - n3][1] if len(self.hist) > n3 else {}
        movs = [(self.hist[-1][1][k] - then[k]) for k in self.hist[-1][1] if k in then]
        agree = sum(1 for x in movs if x * d > 0) / len(movs) if movs else 0
        b = self.k.current if self.k else None
        info = (f"3s {m3:+7.2f} (need {need:5.2f})  10s {m10:+7.2f}  agree {agree:4.0%} of {len(movs)}"
                f"  sigma1s {sig:4.2f}")
        if abs(m3) < need:
            return 0, info + "  | no momentum"
        if m10 * d < abs(m3) * 0.8:
            return 0, info + "  | 10s not building"
        if len(movs) < 8 or agree < a.agree:
            return 0, info + "  | venues split"
        if b is None or b.yes_bid() is None or b.yes_ask() is None:
            return 0, info + "  | no kalshi book"
        left = b.close_ts - now
        if left < a.min_left:
            return 0, info + f"  | {left:.0f}s left"
        bid, ask = b.yes_bid(), b.yes_ask()
        if ask - bid > a.max_spread + 1e-9:
            return 0, info + f"  | spread {ask - bid:.3f}"
        if not (a.lo <= (bid + ask) / 2 <= a.hi):
            return 0, info + f"  | price {bid:.2f} in tail"
        return d, info

    # ---------------------------------------------------------------- paper fills
    def out(self, rec):
        rec["t"] = round(time.time(), 3)
        if self.log:
            self.log.write(json.dumps(rec) + "\n")

    async def enter(self, v, d, now):
        b = self.k.current
        if v.entry_mode == "taker":
            v.busy = True
            try:
                await asyncio.sleep(self.a.latency)          # what our order would meet
            finally:
                v.busy = False
            b = self.k.current
            bid, ask = b.yes_bid(), b.yes_ask()
            if bid is None or ask is None:
                return
            px = ask if d > 0 else bid
            v.pos, v.entry, v.best, v.t_in = d, px, px, time.time()
            v.fee_in = taker_fee(px)
            v.peak = self.cons[-1][1]
            v.ticker = b.ticker
            self.say(v, f"IN  {'BUY YES' if d > 0 else 'SELL YES'} at {px:.3f} (taker, fee {v.fee_in:.2f})")
        else:
            bid, ask = b.yes_bid(), b.yes_ask()
            px = bid if d > 0 else ask                        # join our side of the book
            v.pending = (d, px, now + 3.0, b.ticker)
            self.say(v, f"REST {'buy' if d > 0 else 'sell'} YES at {px:.3f} (maker)")

    def close(self, v, px, why, taker):
        fee = taker_fee(px) if taker else 0.0
        gross = v.pos * (px - v.entry)
        net = gross - fee - getattr(v, "fee_in", 0.0)
        v.trades.append(net)
        self.say(v, f"OUT {why}: {'sell' if v.pos > 0 else 'buy'} YES at {px:.3f} | "
                    f"{gross * 100:+.1f}c gross, {net * 100:+.1f}c net | held {time.time() - v.t_in:.1f}s"
                    f" | total {v.pnl() * 100:+.1f}c over {len(v.trades)}")
        self.out({"ev": "close", "v": v.name.strip(), "pos": v.pos, "entry": v.entry, "exit": px,
                  "why": why, "net": net, "held": time.time() - v.t_in})
        v.pos, v.entry, v.best, v.fee_in, v.peak = 0, None, None, 0.0, None
        v.cool = time.time() + self.a.cooldown

    def manage(self, v, now, sig):
        b = self.k.current
        if b is None:
            return
        bid, ask = b.yes_bid(), b.yes_ask()
        if bid is None or ask is None:
            return
        # resting maker entry
        if v.pending:
            d, px, exp, tk = v.pending
            if tk != b.ticker or now > exp:
                v.pending = None
                self.say(v, "     maker buy not filled, cancelled")
                return
            # someone sold to our bid (ask came down to it) / bought our offer
            if (d > 0 and ask <= px) or (d < 0 and bid >= px):
                v.pending = None
                v.pos, v.entry, v.best, v.t_in, v.fee_in = d, px, px, now, 0.0
                v.peak = self.cons[-1][1]
                v.ticker = b.ticker
                self.say(v, f"IN  maker filled at {px:.3f}")
            return
        if not v.pos:
            return
        if b.ticker != getattr(v, "ticker", b.ticker):    # window rolled under us (shouldn't happen)
            self.close(v, v.entry, "window ended", False)
            return
        exitpx = bid if v.pos > 0 else ask                 # where we can get out now
        v.best = max(v.best, exitpx) if v.pos > 0 else min(v.best, exitpx)
        p = self.cons[-1][1]
        v.peak = max(v.peak, p) if v.pos > 0 else min(v.peak, p)
        left = b.close_ts - now
        # take profit (resting maker order: fills once the book trades through it)
        if v.tp is not None:
            tgt = v.entry + v.pos * v.tp
            if (v.pos > 0 and bid >= tgt) or (v.pos < 0 and ask <= tgt):
                self.close(v, tgt, "take profit", False)
                return
        if v.pos * (exitpx - v.entry) <= -v.stop:
            self.close(v, exitpx, f"{v.stop * 100:.0f}c stop", True)
            return
        if v.trail is not None and v.pos * (v.best - exitpx) >= v.trail:
            self.close(v, exitpx, f"trailing {v.trail * 100:.0f}c", True)
            return
        if sig and v.pos * (v.peak - p) >= self.a.rev_k * sig * math.sqrt(3) and now - v.t_in > 1:
            self.close(v, exitpx, f"momentum broke (gave back ${abs(v.peak - p):.0f})", True)
            return
        if left < 20:
            self.close(v, exitpx, "window ending", True)

    def say(self, v, s):
        print(f"{time.strftime('%H:%M:%S', time.gmtime())}  [{v.name}] {s}", flush=True)

    # ---------------------------------------------------------------- main loop
    async def loop(self):
        a = self.a
        t_end = time.time() + a.duration
        next_status = 0
        while time.time() < t_end:
            now = time.time()
            self.sample(now)
            d, info = self.signal(now)
            sig = self.sigma1s()
            for v in self.v:
                self.manage(v, now, sig)
            if d:
                if now - self.last_signal > 1:
                    self.signals += 1
                    b = self.k.current
                    print(f"{time.strftime('%H:%M:%S', time.gmtime())}  SIGNAL {'UP  ' if d > 0 else 'DOWN'} {info}"
                          f"  kalshi {b.yes_bid():.3f}/{b.yes_ask():.3f}", flush=True)
                    self.out({"ev": "signal", "d": d, "info": info, "bid": b.yes_bid(), "ask": b.yes_ask()})
                self.last_signal = now
                for v in self.v:
                    if not v.pos and not v.pending and not v.busy and now >= v.cool:
                        v.busy = v.entry_mode == "taker"
                        asyncio.create_task(self.enter(v, d, now))
            if now >= next_status:
                next_status = now + a.status
                b = self.k.current if self.k else None
                k = (f"{b.ticker[-9:]} {b.yes_bid()}/{b.yes_ask()} {b.close_ts - now:4.0f}s left"
                     if b and b.yes_bid() is not None and b.yes_ask() is not None else "no kalshi book")
                tot = "  ".join(f"{v.name.strip()} {v.pnl() * 100:+.1f}c/{len(v.trades)}"
                                f"{' (in ' + ('+' if v.pos > 0 else '-') + ')' if v.pos else ''}"
                                for v in self.v)
                print(f"{time.strftime('%H:%M:%S', time.gmtime())}  status | {k} | {info} | {tot}", flush=True)
            await asyncio.sleep(a.tick)
        self.report()

    def report(self):
        print("\n=== paper results ===")
        print(f"signals: {self.signals}")
        for v in self.v:
            t = v.trades
            if not t:
                print(f"{v.name}: no trades")
                continue
            wins = sum(1 for x in t if x > 0)
            print(f"{v.name}: {len(t)} trades, {wins} wins ({wins / len(t):.0%}), "
                  f"total {sum(t) * 100:+.1f}c, average {statistics.mean(t) * 100:+.2f}c per trade, "
                  f"best {max(t) * 100:+.1f}c, worst {min(t) * 100:+.1f}c")


async def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--duration", type=float, default=3600)
    ap.add_argument("--log")
    ap.add_argument("--tick", type=float, default=0.05, help="seconds between decisions")
    ap.add_argument("--latency", type=float, default=0.04,
                    help="seconds from signal until a taker order meets Kalshi's book (default 0.04 = here)")
    ap.add_argument("--k", type=float, default=2.5, help="3 s move must be k x normal 3 s move")
    ap.add_argument("--min-move", type=float, default=10.0, help="and at least this many dollars")
    ap.add_argument("--agree", type=float, default=0.7, help="share of fast venues moving the same way")
    ap.add_argument("--min-left", type=float, default=90, help="no entries with fewer seconds left")
    ap.add_argument("--max-spread", type=float, default=0.02)
    ap.add_argument("--lo", type=float, default=0.10)
    ap.add_argument("--hi", type=float, default=0.90)
    ap.add_argument("--rev-k", type=float, default=2.0, help="momentum broke: gave back rev-k x normal 3 s move")
    ap.add_argument("--cooldown", type=float, default=2.0)
    ap.add_argument("--status", type=float, default=30.0, help="seconds between status lines")
    a = ap.parse_args()

    m = Momo(a)
    cons = constituents(False)
    feeds = []
    for ex in list(cons) + list(EXTRA_VENUES):
        if ex in SLOW:
            continue
        if ex in cons:
            feeds.append(FEEDS[ex](cons[ex], m.books))
            feeds.extend(c(cons[ex], m.books) for c in CF_EXTRA_CONNECTIONS.get(ex, []))
        else:
            feeds.extend(c(None, m.books) for c in EXTRA_VENUES[ex])
    m.k = KalshiFeed(KalshiAuth(), "shared")
    tasks = [asyncio.create_task(f.run()) for f in feeds] + [asyncio.create_task(m.k.run())]
    print("PAPER MODE: no orders are sent. Warming up (needs ~1 min of prices)...", flush=True)
    try:
        await m.loop()
    finally:
        for t in tasks:
            t.cancel()


if __name__ == "__main__":
    asyncio.run(main())
