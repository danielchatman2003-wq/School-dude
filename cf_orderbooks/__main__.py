"""Stream BTC order books from every CF Benchmarks constituent exchange.

    python -m cf_orderbooks                    # BTC/USD on all 7 constituents
    python -m cf_orderbooks --eur              # also BTC/EUR (BTCEUR_RTI venues)
    python -m cf_orderbooks --exchanges kraken coinbase
    python -m cf_orderbooks --jsonl books.jsonl --levels 20 --duration 60
    python -m cf_orderbooks --ticks ticks.jsonl          # every single book update
    python -m cf_orderbooks --ticks ticks.jsonl --tick-levels 10 --quiet
    python -m cf_orderbooks --trades trades.jsonl        # every trade, every venue
    python -m cf_orderbooks --vol vol.jsonl              # live vol for every book, every second
    python -m cf_orderbooks --cf-only                    # just the 7 CF constituents
    python -m cf_orderbooks --exchanges binance bybit deribit
"""

import argparse
import asyncio
import json
import logging
import sys
import time

from .constituents import constituents
from . import trades as trades_mod
from . import vol as vol_mod
from .feeds import CF_EXTRA_CONNECTIONS, FEEDS
from .feeds_extra import EXTRA_VENUES
from .kalshi import perp_venues

EXTRA_VENUES = {**EXTRA_VENUES, **perp_venues()}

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


def _pct(x, w):
    return f"{x:>{w}.1f}" if x is not None else f"{'-':>{w}}"


def vol_cols(k, now):
    r = vol_mod.RV.get(k)
    if r is None:
        return f"{'-':>8} {'-':>6} {'-':>6} {'-':>6} {'-':>7}"
    sig = r.dollar_sigma(1)
    return (f"{_pct(r.live(), 8)} {_pct(r.rv(60, now), 6)} "
            f"{_pct(r.rv(300, now), 6)} {_pct(r.rv(900, now), 6)} "
            f"{f'{sig:.2f}' if sig is not None else '-':>7}")


def vol_summary(now):
    """Headline volatility lines (annualized %)."""
    out = []
    c = vol_mod.RV.get(vol_mod.COMPOSITE)
    if c is not None:
        out.append(f"BTC VOL (CF composite mid, realized, annualized %):  LIVE {_pct(c.live(), 5).strip()}  |  "
                   f"1m {_pct(c.rv(60, now), 5).strip()}  |  5m {_pct(c.rv(300, now), 5).strip()}  |  "
                   f"15m {_pct(c.rv(900, now), 5).strip()}")
        s1, s60 = c.dollar_sigma(1), c.dollar_sigma(60)
        if s1 is not None:
            out.append(f"BTC $ MOVE (1-sigma, from live vol):  ±${s1:,.2f} per second  |  "
                       f"±${s60:,.2f} per minute  |  ±${c.dollar_sigma(3600):,.0f} per hour")
    d = vol_mod.IMPLIED.get("DVOL")
    if d is not None:
        line = f"BTC IMPLIED VOL (Deribit DVOL, 30-day):  {d[0]:.2f}  ({now - d[1]:.1f}s ago)"
        if c is not None and c.rv(900, now) is not None:
            line += f"  |  implied - realized 15m: {d[0] - c.rv(900, now):+.1f} vol pts"
        out.append(line)
    return out


def trade_cols(k, now):
    t = trades_mod.TRADES.get(k)
    if t is None or t.last_price is None:
        return f"{'-':>12} {'-':>4} {'0':>6} {'-':>11} {'-':>6}"
    n, _, _ = t.rolling(now)
    per_s, buy_share = t.flow(now)
    side = {"buy": "B", "sell": "S"}.get(t.last_side, "?")
    return (f"{t.last_price:>12g} {side:>4} {n:>6} {f'{per_s:,.0f}':>11} "
            f"{f'{buy_share * 100:.0f}' if buy_share is not None else '-':>6}")


def flow_summary(now):
    """Total traded per second across venues, by quote currency."""
    tot = {}
    for (ex, pair), t in trades_mod.TRADES.items():
        per_s, _ = t.flow(now)
        ccy = "EUR" if pair.endswith("EUR") else "USD"  # USD + USDT + Deribit USD perp
        tot.setdefault(ccy, {"all": 0.0, "cf": 0.0})
        tot[ccy]["all"] += per_s
        if ex in FEEDS:
            tot[ccy]["cf"] += per_s
    out = []
    if "USD" in tot:
        u = tot["USD"]
        out.append(f"BTC $ TRADED (1-min avg):  ${u['all']:,.0f}/s all venues (USD+USDT)  |  "
                   f"${u['cf']:,.0f}/s CF constituents  |  ${u['all'] * 60:,.0f}/min")
    if "EUR" in tot:
        out.append(f"BTC € TRADED (1-min avg):  €{tot['EUR']['all']:,.0f}/s")
    return out


def render(feeds, books):
    now = time.time()
    rate = rates(books, now)
    lat = latencies(books)
    rows = []
    hdr = f"{'exchange':<10} {'pair':<8} {'bid':>12} {'ask':>12} {'spread':>9} {'bps':>6} " \
          f"{'levels':>11} {'upd/s':>7} {'age ms':>6} {'lat ms':>6} " \
          f"{'LIVE VOL':>8} {'rv 1m':>6} {'rv 5m':>6} {'rv 15m':>6} {'σ $/s':>7} " \
          f"{'last trade':>12} {'side':>4} {'trd/1m':>6} {'$/s traded':>11} {'buy %':>6}  status"
    rows.append(hdr)
    rows.append("-" * len(hdr))
    for k, b in sorted(books.items()):
        ex, pair = k
        f = feeds[k]
        bb, ba = b.best_bid(), b.best_ask()
        spread = (ba - bb) if bb and ba else None
        bps = spread / ((ba + bb) / 2) * 1e4 if spread is not None else None
        status = "live" if f.connected and b.updates else ("connecting" if not f.last_error else f.last_error)
        rows.append(
            f"{ex:<10} {pair:<8} "
            f"{bb if bb else '-':>12} {ba if ba else '-':>12} "
            f"{f'{spread:.2f}' if spread is not None else '-':>9} "
            f"{f'{bps:.2f}' if bps is not None else '-':>6} "
            f"{f'{len(b.bids)}/{len(b.asks)}':>11} {rate[(ex, pair)]:>7.1f} "
            f"{f'{(now - b.last_ts) * 1000:.0f}' if b.last_ts else '-':>6} "
            f"{f'{lat[k]:.0f}' if lat.get(k) is not None else '-':>6} "
            f"{vol_cols(k, now)} "
            f"{trade_cols(k, now)}  {status}"
        )
    # consolidated view across the CF constituents' BTC/USD books
    usd = [b for (ex, p), b in books.items() if p == "BTC/USD" and b.bids and b.asks and ex in FEEDS]
    if usd:
        hb = max(usd, key=lambda b: b.best_bid())
        la = min(usd, key=lambda b: b.best_ask())
        rows.append("")
        rows.append(f"BTC/USD best bid {hb.best_bid()} @ {hb.exchange}  |  "
                    f"best ask {la.best_ask()} @ {la.exchange}  |  "
                    f"{len(usd)}/{sum(1 for k in books if k[1] == 'BTC/USD')} venues live")
    rows.extend(vol_summary(now))
    rows.extend(flow_summary(now))
    return "\n".join(rows)


async def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--exchanges", nargs="*",
                    help="subset of: " + " ".join(list(FEEDS) + list(EXTRA_VENUES)))
    ap.add_argument("--cf-only", action="store_true",
                    help="only the CF Benchmarks constituents (no other venues)")
    ap.add_argument("--eur", action="store_true", help="also stream BTC/EUR where it is a constituent")
    ap.add_argument("--interval", type=float, default=0.1, help="seconds between screen/file updates (default 0.1)")
    ap.add_argument("--jsonl", help="append book snapshots to this JSON-lines file each interval")
    ap.add_argument("--levels", type=int, default=25, help="levels per side written to --jsonl")
    ap.add_argument("--ticks", help="append EVERY book update to this JSON-lines file (as it happens)")
    ap.add_argument("--tick-levels", type=int, default=1,
                    help="levels per side in each --ticks line (default 1 = best bid/ask)")
    ap.add_argument("--vol", help="append live/realized vol for every book (+ CF composite and DVOL) "
                                  "to this JSON-lines file every second")
    ap.add_argument("--trades", help="append EVERY trade from every venue to this JSON-lines file")
    ap.add_argument("--duration", type=float, help="stop after N seconds")
    ap.add_argument("--quiet", action="store_true", help="don't print the table")
    args = ap.parse_args()

    logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(message)s")
    cons = constituents(args.eur)
    allv = list(cons) + ([] if args.cf_only else list(EXTRA_VENUES))
    chosen = args.exchanges or allv
    unknown = set(chosen) - set(cons) - set(EXTRA_VENUES)
    if unknown:
        sys.exit(f"unknown venue: {', '.join(unknown)}")

    books = {}
    feed_list = []
    for ex in chosen:
        if ex in cons:
            feed_list.append(FEEDS[ex](cons[ex], books))
            feed_list.extend(cls(cons[ex], books) for cls in CF_EXTRA_CONNECTIONS.get(ex, []))
        else:
            feed_list.extend(cls(None, books) for cls in EXTRA_VENUES[ex])
    # (exchange, pair) -> the feed that maintains that book
    feeds = {(f.name, pair): f for f in feed_list for pair in f.pairs.values()}
    ticks = open(args.ticks, "a", buffering=1 << 20) if args.ticks else None
    if ticks:
        n = args.tick_levels

        def on_update(b):
            if b.bids and b.asks:
                ticks.write(dumps(b.snapshot(n)) + "\n")

        for b in books.values():
            b.listener = on_update
    trade_out = open(args.trades, "a", buffering=1 << 20) if args.trades else None
    if trade_out:
        trades_mod.SINK = lambda rec: trade_out.write(dumps(rec) + "\n")
    tasks = [asyncio.create_task(f.run()) for f in feed_list]
    vol_out = open(args.vol, "a", buffering=1 << 16) if args.vol else None
    tasks.append(asyncio.create_task(vol_mod.sampler(
        books, set(FEEDS), (lambda rec: vol_out.write(dumps(rec) + "\n")) if vol_out else None)))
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
            if trade_out:
                trade_out.flush()
            if vol_out:
                vol_out.flush()
    finally:
        if tty and not args.quiet:
            sys.stdout.write("\033[?25h\n")
        for t in tasks:
            t.cancel()
        await asyncio.wait(tasks, timeout=3)
        if out:
            out.close()
        if ticks:
            ticks.close()
        if trade_out:
            trade_out.close()
        if vol_out:
            vol_out.close()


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
