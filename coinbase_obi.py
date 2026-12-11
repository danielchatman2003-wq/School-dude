"""Standalone, read-only: Coinbase Advanced Trade WebSocket order book with OBI and OFI.

Public feed, no API key. Keeps the full level2 book for each product and prints,
once per interval:

  OBI(1)   top-of-book imbalance   (bid size - ask size) / (bid size + ask size)
  OBI(N)   same over the top N levels on each side (--levels, default 10)
  OBI(bp)  same over all size within --bps basis points of the mid
  OFI      Cont-Kukanov-Stoikov order flow imbalance at the best bid/ask, summed over the
           interval, in BTC (+ = buy pressure)
  MLOFI    the same summed over the top N levels (multi-level OFI)
  TFI      trade flow imbalance: taker buy volume - taker sell volume over the interval

    python coinbase_obi.py                               # BTC-USD, every 1 s
    python coinbase_obi.py --products BTC-USD ETH-USD --interval 0.5 --log cb.jsonl
"""
import argparse
import asyncio
import json
import time

import websockets
from sortedcontainers import SortedDict

URL = "wss://advanced-trade-ws.coinbase.com"


class Book:
    def __init__(self, levels):
        self.bids = SortedDict()   # price -> size
        self.asks = SortedDict()
        self.n = levels
        self.prev = None           # previous top-N ladders, for OFI
        self.ofi = 0.0
        self.mlofi = 0.0
        self.buy = self.sell = 0.0

    def apply(self, side, price, size):
        b = self.bids if side == "bid" else self.asks
        p = float(price)
        if size <= 0:
            b.pop(p, None)
        else:
            b[p] = size

    def ladders(self):
        n = self.n
        bids = [(p, self.bids[p]) for p in self.bids.keys()[-n:][::-1]]   # best first
        asks = [(p, self.asks[p]) for p in self.asks.keys()[:n]]
        return bids, asks

    @staticmethod
    def level_ofi(old_b, new_b, old_a, new_a):
        """Contribution of one level change (Cont, Kukanov & Stoikov 2014)."""
        (pb0, qb0), (pb1, qb1) = old_b, new_b
        (pa0, qa0), (pa1, qa1) = old_a, new_a
        e = 0.0
        e += qb1 if pb1 >= pb0 else 0.0
        e -= qb0 if pb1 <= pb0 else 0.0
        e -= qa1 if pa1 <= pa0 else 0.0
        e += qa0 if pa1 >= pa0 else 0.0
        return e

    def after_update(self):
        """Call once after each message has been applied: accumulates OFI and MLOFI."""
        bids, asks = self.ladders()
        if not bids or not asks:
            return
        if self.prev:
            pb, pa = self.prev
            k = min(len(bids), len(asks), len(pb), len(pa))
            for i in range(k):
                e = self.level_ofi(pb[i], bids[i], pa[i], asks[i])
                self.mlofi += e
                if i == 0:
                    self.ofi += e
        self.prev = (bids, asks)

    def obi(self, bps):
        bids, asks = self.ladders()
        if not bids or not asks:
            return None, None, None, None
        mid = (bids[0][0] + asks[0][0]) / 2
        imb = lambda b, a: (b - a) / (b + a) if b + a > 0 else 0.0  # noqa: E731
        o1 = imb(bids[0][1], asks[0][1])
        on = imb(sum(q for _, q in bids), sum(q for _, q in asks))
        lo, hi = mid * (1 - bps / 1e4), mid * (1 + bps / 1e4)
        bv = sum(self.bids[p] for p in self.bids.irange(lo, mid))
        av = sum(self.asks[p] for p in self.asks.irange(mid, hi))
        return mid, o1, on, imb(bv, av)

    def take(self):
        out = (self.ofi, self.mlofi, self.buy - self.sell, self.buy + self.sell)
        self.ofi = self.mlofi = self.buy = self.sell = 0.0
        return out


async def run(a, books, log):
    async with websockets.connect(URL, ping_interval=10, max_size=2 ** 26) as ws:
        print("connected", URL)
        for ch in ("level2", "market_trades", "heartbeats"):
            await ws.send(json.dumps({"type": "subscribe", "product_ids": a.products, "channel": ch}))
        seq = None
        next_print = time.time() + a.interval
        while True:
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=0.1)
            except asyncio.TimeoutError:
                raw = None
            now = time.time()
            if raw is not None:
                m = json.loads(raw)
                if m.get("type") == "error":
                    print("ERROR", m)
                    continue
                s = m.get("sequence_num")
                if s is not None:
                    if seq is not None and s != seq + 1:
                        raise ConnectionError(f"sequence gap {seq} -> {s}; resyncing")
                    seq = s
                if log and m.get("channel") != "heartbeats":
                    log.write(json.dumps({"recv": now, **m}) + "\n")
                ch = m.get("channel")
                if ch == "l2_data":
                    for ev in m["events"]:
                        b = books[ev["product_id"]]
                        if ev["type"] == "snapshot":
                            b.bids.clear(); b.asks.clear(); b.prev = None  # noqa: E702
                        for u in ev["updates"]:
                            b.apply("bid" if u["side"] == "bid" else "ask",
                                    u["price_level"], float(u["new_quantity"]))
                        b.after_update()
                elif ch == "market_trades":
                    for ev in m["events"]:
                        if ev["type"] != "update":   # the snapshot is recent history
                            continue
                        for t in ev["trades"]:
                            b = books[t["product_id"]]
                            # Coinbase reports the MAKER side; the taker is the other side
                            if t["side"] == "SELL":
                                b.buy += float(t["size"])
                            else:
                                b.sell += float(t["size"])
            if now >= next_print:
                next_print = now + a.interval
                for pid, b in books.items():
                    mid, o1, on, ob = b.obi(a.bps)
                    if mid is None:
                        continue
                    ofi, mlofi, tfi, vol = b.take()
                    row = {"ts": now, "product": pid, "mid": mid, "obi1": o1, "obiN": on, "obi_bps": ob,
                           "ofi": ofi, "mlofi": mlofi, "tfi": tfi, "volume": vol}
                    if log:
                        log.write(json.dumps({"src": "metrics", **row}) + "\n")
                    print(f"{time.strftime('%H:%M:%S')} {pid} mid {mid:,.2f} | OBI1 {o1:+.3f} "
                          f"OBI{a.levels} {on:+.3f} OBI{a.bps:g}bp {ob:+.3f} | OFI {ofi:+.4f} "
                          f"MLOFI {mlofi:+.4f} | TFI {tfi:+.4f} vol {vol:.4f}")
                    if a.book:
                        print_book(b, a.book, pid)
                        if log:
                            bids = [(p, b.bids[p]) for p in b.bids.keys()[-a.book:][::-1]]
                            asks = [(p, b.asks[p]) for p in b.asks.keys()[:a.book]]
                            log.write(json.dumps({"src": "l2", "ts": now, "product": pid,
                                                  "bids": bids, "asks": asks}) + "\n")


def print_book(b, n, pid):
    """Level 2 ladder: top n asks (highest first) over top n bids, with cumulative size."""
    asks = [(p, b.asks[p]) for p in b.asks.keys()[:n]]
    bids = [(p, b.bids[p]) for p in b.bids.keys()[-n:][::-1]]
    print(f"  {pid} L2 ({len(b.bids)} bid / {len(b.asks)} ask levels)   price        size     cum")
    cum, rows = 0.0, []
    for p, q in asks:
        cum += q
        rows.append(f"  ASK  {p:>14,.2f} {q:>11.6f} {cum:>9.4f}")
    print("\n".join(reversed(rows)))
    if bids and asks:
        print(f"  ---- spread {asks[0][0] - bids[0][0]:.2f} "
              f"({(asks[0][0] - bids[0][0]) / bids[0][0] * 1e4:.2f} bp) ----")
    cum = 0.0
    for p, q in bids:
        cum += q
        print(f"  BID  {p:>14,.2f} {q:>11.6f} {cum:>9.4f}")


async def main(a):
    log = open(a.log, "a", buffering=1) if a.log else None
    while True:
        books = {p: Book(a.levels) for p in a.products}
        try:
            await run(a, books, log)
        except (websockets.exceptions.WebSocketException, OSError, ConnectionError) as e:
            print("reconnecting after", repr(e))
            await asyncio.sleep(1)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--products", nargs="+", default=["BTC-USD"])
    ap.add_argument("--levels", type=int, default=10, help="levels per side for OBI(N) and MLOFI")
    ap.add_argument("--bps", type=float, default=10, help="band around the mid for OBI(bp)")
    ap.add_argument("--interval", type=float, default=1.0, help="seconds between prints")
    ap.add_argument("--book", type=int, default=0, metavar="N",
                    help="also print the level 2 ladder, N levels per side, every interval")
    ap.add_argument("--log")
    try:
        asyncio.run(main(ap.parse_args()))
    except KeyboardInterrupt:
        pass
