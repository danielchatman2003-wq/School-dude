"""Standalone, read-only: one authenticated Kalshi WebSocket carrying
  - the CF Benchmarks feed  (cfbenchmarks_value_5hz + cfbenchmarks_value, BRTI)
  - the trading feed        (orderbook_delta, ticker, trade) for the open KXBTC15M market

Places no orders. Credentials come from the environment, never the repo:
    export KALSHI_API_KEY_ID=...
    export KALSHI_PRIVATE_KEY_PATH=/path/to/key.pem
    python live_ws.py [--seconds 60] [--log out.jsonl] [--market TICKER]
"""
import argparse
import asyncio
import base64
import json
import os
import time
import urllib.parse
import urllib.request

import websockets
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ed25519, padding

REST = "https://api.elections.kalshi.com/trade-api/v2"
WS_PATH = "/trade-api/ws/v2"
WS_URL = "wss://api.elections.kalshi.com" + WS_PATH


def auth_headers():
    key_id = os.environ["KALSHI_API_KEY_ID"]
    with open(os.environ["KALSHI_PRIVATE_KEY_PATH"], "rb") as f:
        key = serialization.load_pem_private_key(f.read(), password=None)
    ts = str(int(time.time() * 1000))
    msg = (ts + "GET" + WS_PATH).encode()
    if isinstance(key, ed25519.Ed25519PrivateKey):
        sig = key.sign(msg)
    else:  # RSA: PSS / SHA-256
        sig = key.sign(msg, padding.PSS(mgf=padding.MGF1(hashes.SHA256()),
                                        salt_length=padding.PSS.DIGEST_LENGTH), hashes.SHA256())
    return {"KALSHI-ACCESS-KEY": key_id,
            "KALSHI-ACCESS-SIGNATURE": base64.b64encode(sig).decode(),
            "KALSHI-ACCESS-TIMESTAMP": ts}


def current_market(series="KXBTC15M"):
    q = urllib.parse.urlencode({"series_ticker": series, "status": "open", "limit": 20})
    with urllib.request.urlopen(f"{REST}/markets?{q}", timeout=10) as r:
        ms = json.loads(r.read())["markets"]
    return min(ms, key=lambda m: m["close_time"])["ticker"] if ms else None


async def main(a):
    ticker = a.market or current_market()
    print("market:", ticker)
    log = open(a.log, "a") if a.log else None
    counts = {}
    end = time.time() + a.seconds
    async with websockets.connect(WS_URL, additional_headers=auth_headers(),
                                  ping_interval=10, max_size=2 ** 24) as ws:
        subs = [{"channels": ["cfbenchmarks_value_5hz"], "index_ids": ["BRTI"]},
                {"channels": ["cfbenchmarks_value"], "index_ids": ["BRTI"]}]
        if ticker:
            subs.append({"channels": ["orderbook_delta", "ticker", "trade"], "market_ticker": ticker})
        for i, p in enumerate(subs, 1):
            await ws.send(json.dumps({"id": i, "cmd": "subscribe", "params": p}))
        while time.time() < end:
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=max(end - time.time(), 0.1))
            except asyncio.TimeoutError:
                break
            now = time.time()
            m = json.loads(raw)
            t, body = m.get("type"), m.get("msg", {})
            counts[t] = counts.get(t, 0) + 1
            if log:
                log.write(json.dumps({"recv": now, **m}) + "\n")
            if t == "cfbenchmarks_value_5hz":
                print(f"{now:.3f} CF5  BRTI {body.get('value_usd')}  "
                      f"cf->us {now * 1000 - body.get('source_ts_ms', now * 1000):.0f} ms")
            elif t == "cfbenchmarks_value":
                print(f"{now:.3f} CF1  avg60 {(body.get('avg_60s_data') or {}).get('value')}")
            elif t in ("subscribed", "error", "ticker", "trade", "orderbook_snapshot"):
                print(f"{now:.3f} {t}: {json.dumps(body)[:200]}")
    print("message counts:", counts)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--seconds", type=float, default=60)
    ap.add_argument("--log")
    ap.add_argument("--market")
    asyncio.run(main(ap.parse_args()))
