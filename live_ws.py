"""Standalone, read-only: Kalshi's 15-minute BTC market (KXBTC15M) over one authenticated
WebSocket, following docs.kalshi.com (WebSocket connection, orderbook_delta, ticker, trade,
cfbenchmarks_value channels).

  orderbook_delta   full YES/NO book: snapshot, then real-time deltas; seq checked per
                    subscription, a gap triggers update_subscription get_snapshot
  ticker, trade     best bid/ask, last trade, volume, open interest
  cfbenchmarks_*    BRTI 5 Hz and 1 Hz with the 60 s average (the settlement index)

Rolls to the next KXBTC15M market when the current one closes (update_subscription
add_markets / delete_markets) and reconnects (re-subscribing) if the server drops us.
Places no orders.

    export KALSHI_API_KEY_ID=...
    export KALSHI_PRIVATE_KEY_PATH=/path/to/key.pem
    python live_ws.py                        # one line per second
    python live_ws.py --book 10 --log k.jsonl
    python live_ws.py --raw                  # also print every message
"""
import argparse
import asyncio
import base64
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime

import websockets
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ed25519, padding

HOST = "api.elections.kalshi.com"      # docs: production, "also supported" host
REST = f"https://{HOST}/trade-api/v2"
WS_PATH = "/trade-api/ws/v2"
WS_URL = f"wss://{HOST}{WS_PATH}"
SERIES = "KXBTC15M"


# ---------------------------------------------------------------- auth / REST
def load_key():
    with open(os.environ["KALSHI_PRIVATE_KEY_PATH"], "rb") as f:
        return os.environ["KALSHI_API_KEY_ID"], serialization.load_pem_private_key(f.read(), password=None)


def auth_headers(key_id, key, method="GET", path=WS_PATH):
    """KALSHI-ACCESS-* headers: sign timestamp_ms + method + path."""
    ts = str(int(time.time() * 1000))
    msg = (ts + method + path).encode()
    if isinstance(key, ed25519.Ed25519PrivateKey):
        sig = key.sign(msg)
    else:  # RSA: PSS / SHA-256, salt = digest length
        sig = key.sign(msg, padding.PSS(mgf=padding.MGF1(hashes.SHA256()),
                                        salt_length=padding.PSS.DIGEST_LENGTH), hashes.SHA256())
    return {"KALSHI-ACCESS-KEY": key_id,
            "KALSHI-ACCESS-SIGNATURE": base64.b64encode(sig).decode(),
            "KALSHI-ACCESS-TIMESTAMP": ts}


def iso(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


def next_market():
    """The open KXBTC15M market that closes soonest."""
    q = urllib.parse.urlencode({"series_ticker": SERIES, "status": "open", "limit": 50})
    with urllib.request.urlopen(f"{REST}/markets?{q}", timeout=10) as r:
        ms = [m for m in json.loads(r.read())["markets"] if iso(m["close_time"]) > time.time()]
    return min(ms, key=lambda m: m["close_time"]) if ms else None


# ---------------------------------------------------------------- book
class Book:
    """Kalshi book: resting YES bids and NO bids, price in dollars -> contracts.
    A NO bid at p is a YES ask at 1 - p."""

    def __init__(self):
        self.yes, self.no = {}, {}
        self.prev = None
        self.ofi = 0.0

    def snapshot(self, m):
        self.yes = {float(p): float(q) for p, q in m.get("yes_dollars_fp", [])}
        self.no = {float(p): float(q) for p, q in m.get("no_dollars_fp", [])}
        self.prev = None

    def delta(self, m):
        side = self.yes if m["side"] == "yes" else self.no
        p = float(m["price_dollars"])
        q = side.get(p, 0.0) + float(m["delta_fp"])
        if q <= 1e-9:
            side.pop(p, None)
        else:
            side[p] = q
        self._ofi()

    def top(self):
        """(yes bid, size, yes ask, size)"""
        yb = max(self.yes) if self.yes else None
        nb = max(self.no) if self.no else None
        return (yb, self.yes.get(yb), round(1 - nb, 4) if nb is not None else None, self.no.get(nb))

    def _ofi(self):
        """Cont-Kukanov-Stoikov OFI on the YES top of book, in contracts."""
        yb, qb, ya, qa = self.top()
        if yb is None or ya is None:
            return
        if self.prev:
            pb0, qb0, pa0, qa0 = self.prev
            e = (qb if yb >= pb0 else 0) - (qb0 if yb <= pb0 else 0) \
                - (qa if ya <= pa0 else 0) + (qa0 if ya >= pa0 else 0)
            self.ofi += e
        self.prev = (yb, qb, ya, qa)

    def obi(self, n=1):
        bids = sorted(self.yes.items(), reverse=True)[:n]
        asks = sorted(self.no.items(), reverse=True)[:n]          # best YES ask first
        b, a = sum(q for _, q in bids), sum(q for _, q in asks)
        return (b - a) / (b + a) if b + a else None

    def ladder(self, n):
        asks = [(round(1 - p, 4), q) for p, q in sorted(self.no.items(), reverse=True)[:n]]
        bids = sorted(self.yes.items(), reverse=True)[:n]
        return bids, asks


# ---------------------------------------------------------------- feed
class Feed:
    def __init__(self, a, key_id, key, log):
        self.a, self.key_id, self.key, self.log = a, key_id, key, log
        self.market = None          # REST market dict
        self.book = Book()
        self.sids = {}              # channel -> sid
        self.seq = {}               # sid -> last seq
        self.msg_id = 0
        self.counts = {}
        self.ticker = self.last_trade = None
        self.brti5 = self.avg60 = None
        self.lat = {"book": [], "trade": [], "cf": []}    # ms, exchange ts -> our receive
        self.vol_contracts = 0.0
        self.taker_yes = self.taker_no = 0.0

    async def send(self, ws, cmd, params):
        self.msg_id += 1
        await ws.send(json.dumps({"id": self.msg_id, "cmd": cmd, "params": params}))

    async def roll(self, ws):
        """Switch to the open market that closes next. Tried at most every 2 s: right after a
        close the next market can take a moment to be listed as open, and the REST API
        rate-limits callers who keep asking."""
        now = time.time()
        if now < getattr(self, "next_roll_try", 0):
            return
        self.next_roll_try = now + 2
        try:
            m = await asyncio.to_thread(next_market) if not self.a.market else \
                {"ticker": self.a.market, "close_time": None, "floor_strike": None}
        except (urllib.error.URLError, OSError, ValueError, KeyError) as e:
            print("market lookup failed, retrying in 2 s:", repr(e)[:120])
            return
        if not m or (self.market and m["ticker"] == self.market["ticker"]):
            return
        old = self.market["ticker"] if self.market else None
        self.market, self.book = m, Book()
        print(f"market {m['ticker']}  strike {m.get('floor_strike')}  closes {m['close_time']}")
        new = [m["ticker"]]
        for ch in ("orderbook_delta", "ticker", "trade"):
            if ch in self.sids:
                await self.send(ws, "update_subscription",
                                {"sids": [self.sids[ch]], "market_tickers": new, "action": "add_markets"})
                if old:
                    await self.send(ws, "update_subscription",
                                    {"sids": [self.sids[ch]], "market_tickers": [old], "action": "delete_markets"})
            else:
                await self.send(ws, "subscribe", {"channels": [ch], "market_tickers": new})

    async def run(self):
        async with websockets.connect(WS_URL, additional_headers=auth_headers(self.key_id, self.key),
                                      ping_interval=10, max_size=2 ** 24) as ws:
            print("connected", WS_URL)
            self.sids, self.seq, self.market = {}, {}, None    # subscriptions don't survive a reconnect
            await self.send(ws, "subscribe", {"channels": ["cfbenchmarks_value_5hz"], "index_ids": ["BRTI"]})
            await self.send(ws, "subscribe", {"channels": ["cfbenchmarks_value"], "index_ids": ["BRTI"]})
            await self.roll(ws)
            next_print = time.time() + 1
            while True:
                if (not self.market and not self.a.market) or (
                        self.market and self.market.get("close_time") and time.time() > iso(self.market["close_time"]) + 2):
                    await self.roll(ws)
                try:
                    raw = await asyncio.wait_for(ws.recv(), timeout=0.2)
                except asyncio.TimeoutError:
                    raw = None
                now = time.time()
                if raw is not None:
                    await self.handle(ws, json.loads(raw), raw, now)
                if now >= next_print:
                    next_print = now + self.a.interval
                    self.report()

    async def handle(self, ws, m, raw, now):
        t, body, sid = m.get("type"), m.get("msg", {}), m.get("sid")
        self.counts[t] = self.counts.get(t, 0) + 1
        if self.log:
            self.log.write(json.dumps({"recv": now, **m}) + "\n")
        if self.a.raw:
            print(f"{now:.3f}", raw[:400])
        if sid is not None and m.get("seq") is not None:
            last = self.seq.get(sid)
            if last is not None and m["seq"] != last + 1 and sid == self.sids.get("orderbook_delta"):
                print(f"seq gap on book ({last} -> {m['seq']}); requesting snapshot")
                await self.send(ws, "update_subscription", {"sids": [sid], "action": "get_snapshot",
                                                            "market_tickers": [self.market["ticker"]]})
            self.seq[sid] = m["seq"]
        mt = body.get("market_ticker") if isinstance(body, dict) else None
        cur = self.market["ticker"] if self.market else None
        if t == "subscribed":
            self.sids[body["channel"]] = body["sid"]
        elif t == "error":
            print("ERROR", body)
        elif t == "orderbook_snapshot" and mt == cur:
            self.book.snapshot(body)
            if not body.get("yes_dollars_fp") and not body.get("no_dollars_fp") and self.market.get("close_time") \
                    and now > iso(self.market["close_time"]):
                await self.roll(ws)          # empty snapshot: market determined
        elif t == "orderbook_delta" and mt == cur:
            self.book.delta(body)
            if body.get("ts_ms"):
                self.lat["book"].append(now * 1000 - body["ts_ms"])
        elif t == "ticker" and mt == cur:
            self.ticker = body
        elif t == "trade" and mt == cur:
            self.last_trade = body
            n = float(body.get("count_fp") or 0)
            self.vol_contracts += n
            if body.get("taker_outcome_side", body.get("taker_side")) == "yes":
                self.taker_yes += n
            else:
                self.taker_no += n
            if body.get("ts_ms"):
                self.lat["trade"].append(now * 1000 - body["ts_ms"])
        elif t == "cfbenchmarks_value_5hz" and body.get("index_id") == "BRTI":
            self.brti5 = float(body["value_usd"])
            self.lat["cf"].append(now * 1000 - body["source_ts_ms"])
        elif t == "cfbenchmarks_value" and body.get("index_id") == "BRTI":
            self.avg60 = (body.get("avg_60s_data") or {}).get("value")

    def report(self):
        if not self.market:
            print("no open market")
            return
        yb, ybq, ya, yaq = self.book.top()
        med = lambda x: sorted(x)[len(x) // 2] if x else float("nan")  # noqa: E731
        lt = self.last_trade or {}
        strike = self.market.get("floor_strike")
        left = iso(self.market["close_time"]) - time.time() if self.market.get("close_time") else 0
        fmt = lambda v, f: format(v, f) if v is not None else "-"  # noqa: E731
        obi1 = self.book.obi(1)
        row = {"ts": time.time(), "market": self.market["ticker"], "strike": strike, "brti": self.brti5,
               "avg60": self.avg60, "yes_bid": yb, "yes_bid_size": ybq, "yes_ask": ya, "yes_ask_size": yaq,
               "obi1": obi1, "obi5": self.book.obi(5), "ofi": self.book.ofi,
               "taker_yes": self.taker_yes, "taker_no": self.taker_no,
               "lat_book_ms": med(self.lat["book"]), "lat_trade_ms": med(self.lat["trade"]),
               "lat_cf_ms": med(self.lat["cf"])}
        if self.log:
            self.log.write(json.dumps({"src": "metrics", **row}) + "\n")
        # the NO side is the mirror: NO bid = best NO bid, NO ask = 1 - best YES bid
        nb, nbq = (round(1 - ya, 4), yaq) if ya is not None else (None, None)
        na, naq = (round(1 - yb, 4), ybq) if yb is not None else (None, None)
        taker = lt.get("taker_outcome_side", lt.get("taker_side", "-"))
        print(f"{time.strftime('%H:%M:%S')} {self.market['ticker']} K {strike} {left:4.0f}s left | "
              f"BRTI {fmt(self.brti5, ',.2f')} avg60 {self.avg60}\n"
              f"    YES bid {fmt(yb, '.4f')} x{fmt(ybq, '.0f')}  ask {fmt(ya, '.4f')} x{fmt(yaq, '.0f')}   "
              f"NO bid {fmt(nb, '.4f')} x{fmt(nbq, '.0f')}  ask {fmt(na, '.4f')} x{fmt(naq, '.0f')}   "
              f"OBI1 {fmt(obi1, '+.2f')} OFI {self.book.ofi:+.0f} (+ = toward YES)\n"
              f"    last YES {lt.get('yes_price_dollars', '-')} / NO {lt.get('no_price_dollars', '-')} "
              f"x{lt.get('count_fp', '-')} taker {taker} | taker YES/NO {self.taker_yes:.0f}/{self.taker_no:.0f} | "
              f"lag ms book {med(self.lat['book']):.0f} trade {med(self.lat['trade']):.0f} "
              f"CF {med(self.lat['cf']):.0f}")
        if self.a.book:
            self.print_books(self.a.book)
        self.book.ofi = self.taker_yes = self.taker_no = 0.0
        for v in self.lat.values():
            v.clear()

    def print_books(self, n):
        """YES book and NO book side by side. Each side's bids are its own resting orders;
        its asks are the other side's bids (a NO bid at p sells YES at 1 - p, and vice versa)."""
        yes_bids = sorted(self.book.yes.items(), reverse=True)[:n]
        no_bids = sorted(self.book.no.items(), reverse=True)[:n]
        yes_asks = [(round(1 - p, 4), q) for p, q in no_bids]     # best (lowest) first
        no_asks = [(round(1 - p, 4), q) for p, q in yes_bids]
        cell = lambda r: f"{r[0]:.4f} {r[1]:>10.2f}" if r else " " * 17  # noqa: E731
        print(f"    {'YES':^24}   {'NO':^24}")
        for i in reversed(range(n)):
            print(f"    ask {cell(yes_asks[i] if i < len(yes_asks) else None)}   "
                  f"ask {cell(no_asks[i] if i < len(no_asks) else None)}")
        print(f"    {'-' * 21}   {'-' * 21}")
        for i in range(n):
            print(f"    bid {cell(yes_bids[i] if i < len(yes_bids) else None)}   "
                  f"bid {cell(no_bids[i] if i < len(no_bids) else None)}")


async def main(a):
    key_id, key = load_key()
    log = open(a.log, "a", buffering=1) if a.log else None
    feed = Feed(a, key_id, key, log)
    end = time.time() + a.seconds if a.seconds else float("inf")
    while time.time() < end:
        try:
            await asyncio.wait_for(feed.run(), timeout=max(end - time.time(), 0.1) if a.seconds else None)
        except asyncio.TimeoutError:
            break
        except (websockets.exceptions.WebSocketException, OSError) as e:
            print("reconnecting after", repr(e)[:200])
            await asyncio.sleep(1)
    print("message counts:", feed.counts)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--seconds", type=float, default=0, help="0 = run until stopped")
    ap.add_argument("--interval", type=float, default=1.0)
    ap.add_argument("--book", type=int, default=0, metavar="N", help="print the YES ladder, N levels a side")
    ap.add_argument("--market", help="a fixed market ticker instead of the open KXBTC15M one")
    ap.add_argument("--log")
    ap.add_argument("--raw", action="store_true", help="print every message")
    try:
        asyncio.run(main(ap.parse_args()))
    except KeyboardInterrupt:
        pass
