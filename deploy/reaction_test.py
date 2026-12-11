"""How fast do other bots reprice Kalshi after BTC moves? Record first (see header of kalshi_cf.py and
--ticks in __main__), then: python3 deploy/reaction_test.py <folder with rx_k.jsonl and rx_cb.jsonl>"""
import json, sys, bisect, statistics
S = sys.argv[1]
K, B5, CB = [], [], []
for l in open(S + "/rx_k.jsonl"):
    r = json.loads(l)
    if r["src"] == "kbook" and r.get("bid") is not None and r.get("ask") is not None and r.get("k_ts"):
        K.append((r["k_ts"] / 1000, (r["bid"] + r["ask"]) / 2, r["recv"]))
    elif r["src"] == "brti5":
        B5.append((r["cf_ts"] / 1000, r["v"], r["k_ts"] / 1000, r["recv"]))
for l in open(S + "/rx_cb.jsonl"):
    r = json.loads(l)
    if r.get("bids") and r.get("asks") and r.get("exch_ts"):
        CB.append((r["exch_ts"], (r["bids"][0][0] + r["asks"][0][0]) / 2, r["recv_ts"]))
K.sort(); CB.sort(); B5.sort()
# kalshi mid changes only
KC = [(t, m, m - K[i - 1][1]) for i, (t, m, _) in enumerate(K) if i and m != K[i - 1][1]]
kt = [x[0] for x in KC]
print(f"kalshi book updates {len(K)}, mid changes {len(KC)}; coinbase updates {len(CB)}; BRTI 5Hz ticks {len(B5)}")
if B5:
    print("price level: BRTI", B5[0][1], "->", B5[-1][1], "| Kalshi mid", K[0][1], "->", K[-1][1])

def events(series, thr, win):
    """times when price moved >= thr within win seconds; one event per move."""
    ev, j, last = [], 0, -9
    for i, (t, p, *_ ) in enumerate(series):
        while series[j][0] < t - win:
            j += 1
        lo = min(x[1] for x in series[j:i + 1]); hi = max(x[1] for x in series[j:i + 1])
        if t - last < 2:
            continue
        if p - lo >= thr: ev.append((t, +1)); last = t
        elif hi - p >= thr: ev.append((t, -1)); last = t
    return ev

def react(ev, label):
    lags = []
    for t0, d in ev:
        i = bisect.bisect_left(kt, t0 - 0.5)
        for t, m, dm in KC[i:]:
            if t > t0 + 3: break
            if dm * d > 0:
                lags.append((t - t0) * 1000); break
    if not lags:
        print(label, "no reactions found"); return
    lags.sort()
    print(f"{label}: {len(ev)} moves, Kalshi repriced same way in {len(lags)}; "
          f"lag ms p10 {lags[len(lags)//10]:.0f}  median {statistics.median(lags):.0f}  p90 {lags[int(len(lags)*.9)]:.0f}  "
          f"(negative = Kalshi moved first)")

for thr in (8, 15):
    react(events(CB, thr, 0.5), f"Coinbase move >= ${thr} in 0.5s")
for thr in (8, 15):
    react(events([(a, b) for a, b, *_ in B5], thr, 1.0), f"BRTI move >= ${thr} in 1s (CF timestamp)")
# our own delays on the same data
if K: print("Kalshi book -> us median ms", round(statistics.median([(r - t) * 1000 for t, _, r in K]), 1))
if CB: print("Coinbase -> us median ms", round(statistics.median([(r - t) * 1000 for t, _, r in CB]), 1))

# cross-correlation: at what lag do Kalshi's price changes best line up with BTC's?
import math
BIN = 0.025
def binned(series, t0, n):
    out = [0.0] * n
    for i in range(1, len(series)):
        k = int((series[i][0] - t0) / BIN)
        if 0 <= k < n:
            out[k] += series[i][1] - series[i - 1][1]
    return out
t0 = max(K[0][0], CB[0][0]) + 2; t1 = min(K[-1][0], CB[-1][0]) - 2; n = int((t1 - t0) / BIN)
kb = binned([(t, m) for t, m, _ in K], t0, n)
for name, ser in (("Coinbase", [(t, p) for t, p, _ in CB]), ("BRTI (CF time)", [(a, b) for a, b, *_ in B5])):
    xb = binned(ser, t0, n)
    best = []
    for lag in range(-40, 81):           # -1 s .. +2 s
        # positive lag: Kalshi moves 'lag' bins AFTER BTC
        pairs = [(xb[i], kb[i + lag]) for i in range(max(0, -lag), min(n, n - lag))]
        sx = sum(a * a for a, _ in pairs); sy = sum(b * b for _, b in pairs)
        c = sum(a * b for a, b in pairs) / math.sqrt(sx * sy) if sx and sy else 0
        best.append((c, lag * BIN * 1000))
    best.sort(reverse=True)
    print(f"{name} -> Kalshi: strongest link when Kalshi moves {best[0][1]:+.0f} ms after it (corr {best[0][0]:.3f}); "
          f"next {best[1][1]:+.0f} ms, {best[2][1]:+.0f} ms")
