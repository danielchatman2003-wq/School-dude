"""Read-only: Kalshi's own CF Benchmarks feeds + the Kalshi 15-min BTC order book.

No exchanges of our own. Everything comes over ONE authenticated Kalshi WebSocket:
  - cfbenchmarks_value_5hz  BRTI at up to 5 ticks/s (CF's full publication rate)
  - cfbenchmarks_value      BRTI once/s, with Kalshi's trailing 60 s average and the
                            quarter-hour final-minute average (what KXBTC15M settles on)
  - orderbook_delta         the current KXBTC15M market's order book (L2)

Places no orders.

    python -m cf_orderbooks.kalshi_cf                 # live screen, once a second
    python -m cf_orderbooks.kalshi_cf --log cf.jsonl  # also log every tick
"""
import argparse
import asyncio
import json
import statistics
import time
from collections import deque

import websockets

from .kalshi import WS_HOSTS, WS_PATH, KalshiAuth, KalshiBook, iso, open_markets


class State:
    def __init__(self):
        self.v5 = None            # (value, source_ts_ms, kalshi_received_ms, our_recv_ms)
        self.v1 = None            # (value, avg60, avg60_n, final15, final15_n, source_ms, recv_ms)
        self.ticks5 = deque(maxlen=600)    # (our_recv_s, value) last ~2 min of 5 Hz ticks
        self.lat5 = deque(maxlen=300)      # (cf->kalshi ms, kalshi->us ms, cf->us ms)
        self.lat1 = deque(maxlen=120)
        self.n5 = self.n1 = self.nbook = 0
        self.book: KalshiBook | None = None
        self.market = None


async def run(args):
    auth = KalshiAuth()
    st = State()
    log = open(args.log, "a") if args.log else None
    end = time.time() + args.duration if args.duration else None

    def pick_market():
        ms = [m for m in open_markets() if iso(m["close_time"]) > time.time()]
        return ms[0] if ms else None

    while end is None or time.time() < end:
        try:
            async with websockets.connect(WS_HOSTS[args.host], additional_headers=auth.headers("GET", WS_PATH),
                                          ping_interval=10, max_size=2 ** 24) as ws:
                await ws.send(json.dumps({"id": 1, "cmd": "subscribe", "params": {
                    "channels": ["cfbenchmarks_value_5hz"], "index_ids": ["BRTI"]}}))
                await ws.send(json.dumps({"id": 2, "cmd": "subscribe", "params": {
                    "channels": ["cfbenchmarks_value"], "index_ids": ["BRTI"]}}))
                m = await asyncio.to_thread(pick_market)
                book_sid = None

                async def sub_book(m):
                    st.market = m
                    st.book = KalshiBook(m["ticker"], iso(m["close_time"]),
                                         float(m.get("floor_strike") or 0) or None)
                    await ws.send(json.dumps({"id": 3, "cmd": "subscribe", "params": {
                        "channels": ["orderbook_delta"], "market_ticker": m["ticker"]}}))

                if m:
                    await sub_book(m)
                next_print = time.time()
                while end is None or time.time() < end:
                    # roll to the next market when this one closes
                    if st.book and time.time() > st.book.close_ts + 2:
                        m2 = await asyncio.to_thread(pick_market)
                        if m2 and m2["ticker"] != st.book.ticker:
                            if book_sid is not None:
                                await ws.send(json.dumps({"id": 4, "cmd": "unsubscribe",
                                                          "params": {"sids": [book_sid]}}))
                            await sub_book(m2)
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=0.25)
                    except asyncio.TimeoutError:
                        raw = None
                    now = time.time()
                    if raw is not None:
                        msg = json.loads(raw)
                        t = msg.get("type")
                        body = msg.get("msg", {})
                        if t == "cfbenchmarks_value_5hz" and body.get("index_id") == "BRTI":
                            v = float(body["value_usd"])
                            src, kr = body["source_ts_ms"], body["received_at"]
                            st.v5 = (v, src, kr, now * 1000)
                            st.ticks5.append((now, v))
                            st.lat5.append((kr - src, now * 1000 - kr, now * 1000 - src))
                            st.n5 += 1
                            if log:
                                log.write(json.dumps({"src": "brti5", "v": v, "cf_ts": src, "k_ts": kr,
                                                      "recv": now}) + "\n")
                        elif t == "cfbenchmarks_value" and body.get("index_id") == "BRTI":
                            d = json.loads(body.get("data") or "{}")
                            v = float(d.get("value")) if d.get("value") is not None else None
                            src = d.get("time")
                            a60 = body.get("avg_60s_data") or {}
                            f15 = body.get("last_60s_windowed_average_15min") or {}
                            st.v1 = (v, float(a60["value"]) if a60.get("value") else None, a60.get("window_size"),
                                     float(f15["value"]) if f15.get("value") else None, f15.get("window_size"),
                                     src, now * 1000)
                            if src:
                                st.lat1.append(now * 1000 - src)
                            st.n1 += 1
                            if log:
                                log.write(json.dumps({"src": "brti1", "v": v, "avg60": st.v1[1], "n60": st.v1[2],
                                                      "final15": st.v1[3], "n15": st.v1[4], "cf_ts": src,
                                                      "recv": now}) + "\n")
                        elif t == "orderbook_snapshot" and st.book and body.get("market_ticker") == st.book.ticker:
                            book_sid = msg.get("sid", book_sid)
                            st.book.snapshot(body)
                            st.nbook += 1
                        elif t == "orderbook_delta" and st.book and body.get("market_ticker") == st.book.ticker:
                            st.book.delta(body)
                            st.nbook += 1
                            if log:
                                log.write(json.dumps({"src": "kbook", "bid": st.book.yes_bid(),
                                                      "ask": st.book.yes_ask(), "k_ts": body.get("ts_ms"),
                                                      "recv": now}) + "\n")
                        elif t == "error":
                            print("kalshi error:", body, flush=True)
                    if now >= next_print:
                        next_print = now + args.every
                        render(st, now)
        except Exception as e:  # reconnect
            print(f"connection error: {e!r}; reconnecting", flush=True)
            await asyncio.sleep(1)
    if log:
        log.close()


def render(st, now):
    ts = time.strftime("%H:%M:%S", time.gmtime(now))
    out = [f"=== {ts} UTC"]
    if st.v5:
        v, src, kr, rc = st.v5
        recent = [x for t, x in st.ticks5 if now - t <= 1.0]
        p10 = next((x for t, x in reversed(st.ticks5) if now - t >= 10), None)
        p60 = next((x for t, x in reversed(st.ticks5) if now - t >= 60), None)
        l = list(st.lat5)
        med = lambda i: statistics.median(x[i] for x in l) if l else float("nan")
        out.append(f"BRTI 5Hz   {v:,.2f}   ticks last 1s {len(recent)}   "
                   f"move 10s {(v - p10) if p10 else float('nan'):+.2f}  60s {(v - p60) if p60 else float('nan'):+.2f}")
        out.append(f"  latency  CF->Kalshi {med(0):.0f} ms   Kalshi->us {med(1):.0f} ms   CF->us {med(2):.0f} ms (median)")
    else:
        out.append("BRTI 5Hz   waiting...")
    if st.v1:
        v, a60, n60, f15, n15, src, rc = st.v1
        lat = statistics.median(st.lat1) if st.lat1 else float("nan")
        out.append(f"BRTI 1/s   {v if v is None else f'{v:,.2f}'}   60s avg {a60 if a60 is None else f'{a60:,.2f}'} (n={n60})"
                   f"   final-minute 15m avg {f15 if f15 is None else f'{f15:,.2f}'} (n={n15})   CF->us {lat:.0f} ms")
    if st.book:
        b, k = st.book, st.market
        left = b.close_ts - now
        bid, ask = b.yes_bid(), b.yes_ask()
        dist = (st.v5[0] - b.strike) if (st.v5 and b.strike) else None
        top = lambda d, n=3: [(round(p, 3), int(q)) for p, q in list(reversed(d.items()))[:n]]
        out.append(f"KALSHI     {b.ticker}  price to beat {b.strike:,.2f}  BRTI vs strike "
                   f"{dist if dist is None else f'{dist:+.2f}'}  left {left:.0f}s")
        out.append(f"  YES {bid}/{ask}   bids {top(b.yes)}   asks {[(round(1 - p, 3), q) for p, q in top(b.no)]}"
                   f"   book msgs {st.nbook}")
    print("\n".join(out), flush=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--host", choices=list(WS_HOSTS), default="dedicated")
    ap.add_argument("--every", type=float, default=1.0, help="seconds between screen updates")
    ap.add_argument("--duration", type=float, default=0, help="stop after N seconds (0 = run forever)")
    ap.add_argument("--log", help="append every tick to this JSON-lines file")
    asyncio.run(run(ap.parse_args()))


if __name__ == "__main__":
    main()
