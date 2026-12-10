"""Trade records, per-market trade statistics and de-duplication.

Every venue's trades are normalised to:

    {"exchange", "pair", "price", "qty", "side", "trade_id", "exch_ts", "recv_ts"}

`side` is the TAKER (aggressor) side, "buy" or "sell". `notional` is the
trade's value in the quote currency (USD, USDT or EUR). `qty` is in the same
unit as that venue's order book (BTC everywhere except Deribit BTC-PERPETUAL,
where it is USD notional). `side_inferred: true` is added where the exchange
doesn't publish the aggressor side and it was inferred from the quote (LMAX).
`block_trade: true` marks negotiated off-book trades (Deribit, Bybit), which can
print away from the market and are left out of the on-screen stats;
`liquidation` marks liquidation fills where the venue flags them (Deribit,
Binance futures).
"""

import time
from collections import deque

TRADES: dict = {}        # (exchange, pair) -> TradeStats
SINK = None              # optional callable(record) run for every new trade
_SEEN: dict = {}         # (exchange, pair) -> (deque, set) of recent trade ids
_SEEN_MAX = 20000
WINDOW = 60.0            # seconds of history kept for the rolling stats
QTY_IS_QUOTE = {("deribit", "BTC-PERP")}  # venues whose qty is already in USD


class TradeStats:
    __slots__ = ("count", "last_price", "last_qty", "last_side", "last_ts", "window")

    def __init__(self):
        self.count = 0
        self.last_price = None
        self.last_qty = None
        self.last_side = None
        self.last_ts = 0.0
        self.window = deque()  # (recv_ts, qty, side, notional)

    def add(self, price, qty, side, now, notional):
        self.count += 1
        self.last_price, self.last_qty, self.last_side, self.last_ts = price, qty, side, now
        self.window.append((now, qty, side, notional))

    def rolling(self, now):
        """(trades, buy qty, sell qty) over the last WINDOW seconds."""
        w = self._prune(now)
        buy = sum(q for _, q, s, _ in w if s == "buy")
        sell = sum(q for _, q, s, _ in w if s == "sell")
        return len(w), buy, sell

    def flow(self, now):
        """(notional traded per second, taker-buy share of notional) over the window.
        Notional is in the quote currency (USD, USDT or EUR)."""
        w = self._prune(now)
        if not w:
            return 0.0, None
        total = sum(n for *_, n in w)
        buy = sum(n for _, _, s, n in w if s == "buy")
        return total / WINDOW, (buy / total if total else None)

    def _prune(self, now):
        w = self.window
        while w and now - w[0][0] > WINDOW:
            w.popleft()
        return w


def emit(exchange, pair, price, qty, side, trade_id, exch_ts, started, **extra):
    """Record one trade. Drops trades from before the program started (history
    replayed on subscribe) and duplicates (history replayed on reconnect)."""
    if exch_ts is not None and exch_ts < started - 1.0:
        return
    key = (exchange, pair)
    if trade_id is not None:
        q, s = _SEEN.get(key) or _SEEN.setdefault(key, (deque(), set()))
        if trade_id in s:
            return
        q.append(trade_id)
        s.add(trade_id)
        if len(q) > _SEEN_MAX:
            s.discard(q.popleft())
    now = time.time()
    price, qty = float(price), float(qty)
    notional = qty if key in QTY_IS_QUOTE else price * qty
    st = TRADES.get(key) or TRADES.setdefault(key, TradeStats())
    if not extra.get("block_trade"):  # off-book block trades stay out of the live stats
        st.add(price, qty, side, now, notional)
    if SINK is not None:
        rec = {"exchange": exchange, "pair": pair, "price": price, "qty": qty, "side": side,
               "notional": notional, "trade_id": trade_id, "exch_ts": exch_ts, "recv_ts": now}
        rec.update(extra)
        SINK(rec)
