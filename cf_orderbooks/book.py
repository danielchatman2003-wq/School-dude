"""A local L2 order book (price -> size per side)."""

import time


class Book:
    __slots__ = ("exchange", "pair", "bids", "asks", "updates", "last_ts", "max_depth")

    def __init__(self, exchange: str, pair: str, max_depth: int | None = None):
        self.exchange = exchange
        self.pair = pair
        self.bids: dict[float, float] = {}
        self.asks: dict[float, float] = {}
        self.updates = 0
        self.last_ts = 0.0
        self.max_depth = max_depth  # trim to this many levels (feeds that only maintain top-N)

    # -- mutation -------------------------------------------------------
    def clear(self):
        self.bids.clear()
        self.asks.clear()

    def set_level(self, side: str, price, qty):
        book = self.bids if side == "bid" else self.asks
        p, q = float(price), float(qty)
        if q == 0.0:
            book.pop(p, None)
        else:
            book[p] = q

    def replace(self, bids, asks):
        """Replace the whole book from iterables of (price, qty)."""
        self.bids = {float(p): float(q) for p, q in bids if float(q) != 0.0}
        self.asks = {float(p): float(q) for p, q in asks if float(q) != 0.0}
        self.touch()

    def touch(self):
        if self.max_depth:
            self._trim()
        self.updates += 1
        self.last_ts = time.time()

    def _trim(self):
        n = self.max_depth
        if len(self.bids) > n:
            for p in sorted(self.bids, reverse=True)[n:]:
                del self.bids[p]
        if len(self.asks) > n:
            for p in sorted(self.asks)[n:]:
                del self.asks[p]

    # -- views ----------------------------------------------------------
    def best_bid(self):
        return max(self.bids) if self.bids else None

    def best_ask(self):
        return min(self.asks) if self.asks else None

    def levels(self, n: int = 10):
        b = sorted(self.bids.items(), key=lambda x: -x[0])[:n]
        a = sorted(self.asks.items(), key=lambda x: x[0])[:n]
        return b, a

    def snapshot(self, n: int | None = None):
        b, a = self.levels(n or 10**9)
        return {
            "exchange": self.exchange,
            "pair": self.pair,
            "ts": self.last_ts,
            "bids": b,
            "asks": a,
        }
