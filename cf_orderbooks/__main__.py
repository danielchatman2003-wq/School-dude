"""Stream BTC order books from every CF Benchmarks constituent exchange.

    python -m cf_orderbooks                    # BTC/USD on all 7 constituents
    python -m cf_orderbooks --eur              # also BTC/EUR (BTCEUR_RTI venues)
    python -m cf_orderbooks --exchanges kraken coinbase
    python -m cf_orderbooks --jsonl books.jsonl --levels 20 --duration 60
    python -m cf_orderbooks --ticks ticks.jsonl          # every single book update
    python -m cf_orderbooks --ticks ticks.jsonl --tick-levels 10 --quiet
"""

import argparse
import asyncio
import json
import logging
import sys
import time

from .constituents import constituents
from .feeds import FEEDS

try:
    import orjson

    def dumps(o):
        return orjson.dumps(o).decode()
except ImportError:  # pragma: no cover
    dumps = json.dumps


_prev = {}


def rates(books, now):
    """updates/sec per book since the previous frame (smoothed)."""
    out = {}
    for k, b in books.items():
        t0, n0, r0 = _prev.get(k, (now, b.updates, 0.0))
        dt = now - t0
        r = (b.updates - n0) / dt if dt > 0 else r0
        r = 0.7 * r0 + 0.3 * r if k in _prev else r
        _prev[k] = (now, b.updates, r)
        out[k] = r
    return out


_lat = {}


def latencies(books):
    """exchange-timestamp -> local-receive latency, smoothed per book."""
    for k, b in books.items():
        x = b.latency_ms()
        if x is not None:
            _lat[k] = x if k not in _lat else 0.8 * _lat[k] + 0.2 * x
    return _lat


def render(feeds, books):
    now = time.time()
    rate = rates(books, now)
    lat = latencies(books)
    rows = []
    hdr = f"{'exchange':<10} {'pair':<8} {'bid':>12} {'ask':>12} {'spread':>9} {'bps':>6} " \
          f"{'bid lvls':>8} {'ask lvls':>8} {'upd/s':>7} {'age ms':>7} {'lat ms':>7}  status"
    rows.append(hdr)
    rows.append("-" * len(hdr))
    for k, b in sorted(books.items()):
        ex, pair = k
        f = feeds[ex]
        bb, ba = b.best_bid(), b.best_ask()
        spread = (ba - bb) if bb and ba else None
        bps = spread / ((ba + bb) / 2) * 1e4 if spread is not None else None
        status = "live" if f.connected and b.updates else ("connecting" if not f.last_error else f.last_error)
        rows.append(
            f"{ex:<10} {pair:<8} "
            f"{bb if bb else '-':>12} {ba if ba else '-':>12} "
            f"{f'{spread:.2f}' if spread is not None else '-':>9} "
            f"{f'{bps:.2f}' if bps is not None else '-':>6} "
            f"{len(b.bids):>8} {len(b.asks):>8} {rate[(ex, pair)]:>7.1f} "
            f"{f'{(now - b.last_ts) * 1000:.0f}' if b.last_ts else '-':>7} "
            f"{f'{lat[k]:.0f}' if lat.get(k) is not None else '-':>7}  {status}"
        )
    # consolidated view across all BTC/USD books
    usd = [b for (ex, p), b in books.items() if p == "BTC/USD" and b.bids and b.asks]
    if usd:
        hb = max(usd, key=lambda b: b.best_bid())
        la = min(usd, key=lambda b: b.best_ask())
        rows.append("")
        rows.append(f"BTC/USD best bid {hb.best_bid()} @ {hb.exchange}  |  "
                    f"best ask {la.best_ask()} @ {la.exchange}  |  "
                    f"{len(usd)}/{sum(1 for k in books if k[1] == 'BTC/USD')} venues live")
    return "\n".join(rows)


async def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--exchanges", nargs="*", help="subset of: " + " ".join(FEEDS))
    ap.add_argument("--eur", action="store_true", help="also stream BTC/EUR where it is a constituent")
    ap.add_argument("--interval", type=float, default=0.1, help="seconds between screen/file updates (default 0.1)")
    ap.add_argument("--jsonl", help="append book snapshots to this JSON-lines file each interval")
    ap.add_argument("--levels", type=int, default=25, help="levels per side written to --jsonl")
    ap.add_argument("--ticks", help="append EVERY book update to this JSON-lines file (as it happens)")
    ap.add_argument("--tick-levels", type=int, default=1,
                    help="levels per side in each --ticks line (default 1 = best bid/ask)")
    ap.add_argument("--duration", type=float, help="stop after N seconds")
    ap.add_argument("--quiet", action="store_true", help="don't print the table")
    args = ap.parse_args()

    logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(message)s")
    cons = constituents(args.eur)
    chosen = args.exchanges or list(cons)
    unknown = set(chosen) - set(cons)
    if unknown:
        sys.exit(f"not a CF BTC constituent: {', '.join(unknown)}")

    books = {}
    feeds = {ex: FEEDS[ex](cons[ex], books) for ex in chosen}
    ticks = open(args.ticks, "a", buffering=1 << 20) if args.ticks else None
    if ticks:
        n = args.tick_levels

        def on_update(b):
            if b.bids and b.asks:
                ticks.write(dumps(b.snapshot(n)) + "\n")

        for b in books.values():
            b.listener = on_update
    tasks = [asyncio.create_task(f.run()) for f in feeds.values()]
    out = open(args.jsonl, "a") if args.jsonl else None
    start = time.time()
    tty = sys.stdout.isatty()
    if tty and not args.quiet:
        sys.stdout.write("\033[2J\033[?25l")  # clear once, hide cursor
    try:
        while not args.duration or time.time() - start < args.duration:
            await asyncio.sleep(args.interval)
            if not args.quiet:
                frame = render(feeds, books)
                if tty:  # redraw in place: no full-screen clear, so no flicker
                    sys.stdout.write("\033[H" + frame.replace("\n", "\033[K\n") + "\033[K\033[J")
                    sys.stdout.flush()
                else:
                    print(frame, flush=True)
            if out:
                for b in books.values():
                    if b.updates:
                        out.write(dumps(b.snapshot(args.levels)) + "\n")
                out.flush()
            if ticks:
                ticks.flush()
    finally:
        if tty and not args.quiet:
            sys.stdout.write("\033[?25h\n")
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if out:
            out.close()
        if ticks:
            ticks.close()


if __name__ == "__main__":
    try:
        import uvloop
        run = uvloop.run
    except ImportError:  # pragma: no cover
        run = asyncio.run
    try:
        run(main())
    except KeyboardInterrupt:
        pass
