"""A local L2 order book backed by sorted dicts: best bid/ask in O(1)."""

import time

from sortedcontainers import SortedDict


class Book:
    __slots__ = ("exchange", "pair", "bids", "asks", "updates", "last_ts", "exch_ts",
                 "max_depth", "listener")

    def __init__(self, exchange: str, pair: str, max_depth: int | None = None):
        self.exchange = exchange
        self.pair = pair
        self.bids = SortedDict()  # ascending; best bid is the last key
        self.asks = SortedDict()  # ascending; best ask is the first key
        self.updates = 0
        self.last_ts = 0.0       # local receive time of the last update (epoch s)
        self.exch_ts = None      # exchange timestamp of the last update (epoch s), if the feed sends one
        self.max_depth = max_depth  # feeds that only maintain the top N levels
        self.listener = None     # callable(book), run after every update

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

    def add_qty(self, side: str, price: float, delta: float):
        """Add (or subtract) size at a level; used by order-by-order (L3) feeds."""
        book = self.bids if side == "bid" else self.asks
        q = book.get(price, 0.0) + delta
        if q <= 1e-12:
            book.pop(price, None)
        else:
            book[price] = q

    def overlay_top(self, side: str, price, qty):
        """Apply a newer best bid/ask (from a faster BBO stream) on top of the book:
        levels better than it no longer exist, and its size is current."""
        p, q = float(price), float(qty)
        if side == "bid":
            while self.bids and self.bids.peekitem(-1)[0] > p:
                self.bids.popitem(-1)
            if q:
                self.bids[p] = q
            # a new best bid can't be at or above the best ask
            while self.asks and self.asks.peekitem(0)[0] <= p:
                self.asks.popitem(0)
        else:
            while self.asks and self.asks.peekitem(0)[0] < p:
                self.asks.popitem(0)
            if q:
                self.asks[p] = q
            while self.bids and self.bids.peekitem(-1)[0] >= p:
                self.bids.popitem(-1)

    def replace(self, bids, asks, exch_ts=None):
        """Replace the whole book from iterables of (price, qty)."""
        self.bids = SortedDict({float(p): float(q) for p, q in bids if float(q) != 0.0})
        self.asks = SortedDict({float(p): float(q) for p, q in asks if float(q) != 0.0})
        self.touch(exch_ts)

    def touch(self, exch_ts=None):
        if self.max_depth:
            n = self.max_depth
            while len(self.bids) > n:
                self.bids.popitem(0)    # drop worst (lowest) bid
            while len(self.asks) > n:
                self.asks.popitem(-1)   # drop worst (highest) ask
        self.updates += 1
        self.last_ts = time.time()
        self.exch_ts = exch_ts
        if self.listener:
            self.listener(self)

    # -- views ----------------------------------------------------------
    def best_bid(self):
        return self.bids.peekitem(-1)[0] if self.bids else None

    def best_ask(self):
        return self.asks.peekitem(0)[0] if self.asks else None

    def latency_ms(self):
        """Local receive time minus exchange timestamp (needs NTP-synced clock)."""
        if self.exch_ts is None:
            return None
        return (self.last_ts - self.exch_ts) * 1000

    def levels(self, n: int = 10):
        nb, na = min(n, len(self.bids)), min(n, len(self.asks))
        b = [(p, self.bids[p]) for p in reversed(self.bids.keys()[-nb:])] if nb else []
        a = [(p, self.asks[p]) for p in self.asks.keys()[:na]] if na else []
        return b, a

    def snapshot(self, n: int = 25):
        b, a = self.levels(n)
        return {
            "exchange": self.exchange,
            "pair": self.pair,
            "recv_ts": self.last_ts,
            "exch_ts": self.exch_ts,
            "bids": b,
            "asks": a,
        }
