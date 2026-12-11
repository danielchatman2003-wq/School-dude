"""Measure how late every feed arrives: exchange timestamp -> received here.

    python -m cf_orderbooks.feed_delay --duration 45

Books and trades are measured separately (trade timestamps are usually the
matching time; book timestamps vary by venue). Also checks this machine's
clock against Binance and Coinbase, because every number here assumes the
clock is right."""

import argparse, asyncio, json, os, ssl, statistics, time, urllib.request
from collections import defaultdict

from .constituents import constituents
from . import trades as trades_mod
from .feeds import CF_EXTRA_CONNECTIONS, FEEDS
from .feeds_extra import EXTRA_VENUES as _EV
from .kalshi import perp_venues

EXTRA_VENUES = {**_EV, **perp_venues()}


def clock_offset():
    """local clock minus server clock, ms (RTT-corrected), from two public time APIs."""
    out = {}
    for name, url, get in [
        ("binance", "https://api.binance.com/api/v3/time", lambda j: j["serverTime"] / 1000),
        ("coinbase", "https://api.exchange.coinbase.com/time", lambda j: float(j["epoch"])),
    ]:
        best = None
        for _ in range(5):
            t0 = time.time()
            try:
                ca = os.environ.get("SSL_CERT_FILE") or os.environ.get("REQUESTS_CA_BUNDLE")
                ctx = ssl.create_default_context(cafile=ca) if ca else None
                j = json.loads(urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "feed-delay"}), timeout=5, context=ctx).read())
            except Exception:
                continue
            t1 = time.time()
            off = ((t0 + t1) / 2 - get(j)) * 1000
            if best is None or (t1 - t0) < best[1]:
                best = (off, t1 - t0)
        if best:
            out[name] = (round(best[0], 1), round(best[1] * 1000, 1))
    return out


def q(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(p * len(xs)))]


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--duration", type=float, default=45)
    ap.add_argument("--exchanges", nargs="*")
    a = ap.parse_args()

    cons = constituents(False)
    chosen = a.exchanges or (list(cons) + list(EXTRA_VENUES))
    books, feeds = {}, []
    for ex in chosen:
        if ex in cons:
            feeds.append(FEEDS[ex](cons[ex], books))
            feeds.extend(c(cons[ex], books) for c in CF_EXTRA_CONNECTIONS.get(ex, []))
        else:
            feeds.extend(c(None, books) for c in EXTRA_VENUES[ex])

    book_lat, trade_lat, counts = defaultdict(list), defaultdict(list), defaultdict(int)
    t_start = time.time() + 5          # ignore the first 5 s (snapshots, catch-up)

    def on_book(b):
        counts[b.exchange] += 1
        if b.exch_ts and b.last_ts > t_start:
            book_lat[b.exchange].append((b.last_ts - b.exch_ts) * 1000)

    for b in books.values():
        b.listener = on_book

    def on_trade(rec):
        ts = rec.get("exch_ts") or rec.get("ts_exch") or rec.get("exchange_ts")
        rt = rec.get("recv_ts") or rec.get("ts") or time.time()
        if ts and time.time() > t_start:
            trade_lat[rec.get("exchange")].append((rt - ts) * 1000)

    trades_mod.SINK = on_trade

    print("clock check (our clock minus theirs, ms; request round trip):", clock_offset(), flush=True)
    tasks = [asyncio.create_task(f.run()) for f in feeds]
    await asyncio.sleep(a.duration)
    for t in tasks:
        t.cancel()

    names = sorted(set(counts) | set(trade_lat), key=lambda n: statistics.median(book_lat[n] or trade_lat[n] or [9e9]))
    print(f"\n{'venue':<22}{'updates':>9}  {'BOOK delay ms: p50':>19}{'p90':>8}{'best':>8}   {'TRADE delay ms: p50':>20}{'p90':>8}{'n':>6}")
    for n in names:
        bl, tl = book_lat[n], trade_lat[n]
        bs = f"{statistics.median(bl):19.1f}{q(bl,.9):8.1f}{min(bl):8.1f}" if bl else f"{'no exch time':>19}{'':>16}"
        ts = f"{statistics.median(tl):20.1f}{q(tl,.9):8.1f}{len(tl):6d}" if tl else f"{'-':>20}{'':>14}"
        print(f"{n:<22}{counts[n]:9d}  {bs}   {ts}")
    print("\nclock check again:", clock_offset())

if __name__ == "__main__":
    asyncio.run(main())
