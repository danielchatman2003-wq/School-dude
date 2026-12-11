"""Standalone, read-only: the full Kalshi feed over one authenticated WebSocket.

  CF Benchmarks   cfbenchmarks_value_5hz + cfbenchmarks_value (BRTI)
  Trading         orderbook_delta (full book kept), ticker, trade, market_lifecycle_v2
                  for the open KXBTC15M market, rolling to the next one at close

Places no orders. Credentials come from the environment, never the repo:
    export KALSHI_API_KEY_ID=...
    export KALSHI_PRIVATE_KEY_PATH=/path/to/key.pem
    python live_ws.py                       # summary line once a second
    python live_ws.py --raw --log k.jsonl   # also print every message; log all of them
"""
import argparse
import asyncio
import base64
import json
import os
import time
import urllib.parse
import urllib.request
from datetime import datetime

import websockets
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ed25519, padding

REST = "https://api.elections.kalshi.com/trade-api/v2"
WS_PATH = "/trade-api/ws/v2"
WS_URL = "wss://api.elections.kalshi.com" + WS_PATH


def load_key():
    with open(os.environ["KALSHI_PRIVATE_KEY_PATH"], "rb") as f:
        return os.environ["KALSHI_API_KEY_ID"], serialization.load_pem_private_key(f.read(), password=None)


def auth_headers(key_id, key):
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


def iso(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


def next_market(series="KXBTC15M"):
    q = urllib.parse.urlencode({"series_ticker": series, "status": "open", "limit": 20})
    with urllib.request.urlopen(f"{REST}/markets?{q}", timeout=10) as r:
        ms = [m for m in json.loads(r.read())["markets"] if iso(m["close_time"]) > time.time()]
    return min(ms, key=lambda m: m["close_time"]) if ms else None


class Book:
    """Kalshi book: resting YES bids and NO bids, price (dollars) -> contracts."""

    def __init__(self):
        self.yes, self.no = {}, {}

    def snapshot(self, m):
        self.yes = {float(p): float(q) for p, q in m.get("yes_dollars_fp", [])}
        self.no = {float(p): float(q) for p, q in m.get("no_dollars_fp", [])}

    def delta(self, m):
        side = self.yes if m["side"] == "yes" else self.no
        p = float(m["price_dollars"])
        q = side.get(p, 0.0) + float(m["delta_fp"])
        if q <= 1e-9:
            side.pop(p, None)
        else:
            side[p] = q

    def top(self):
        yb = max(self.yes) if self.yes else None
        nb = max(self.no) if self.no else None
        ya = round(1 - nb, 4) if nb is not None else None   # a NO bid at p is a YES ask at 1-p
        return yb, self.yes.get(yb), ya, self.no.get(nb)


async def run(a, key_id, key, log, st):
    async with websockets.connect(WS_URL, additional_headers=auth_headers(key_id, key),
                                  ping_interval=10, max_size=2 ** 24) as ws:
        print("connected", WS_URL)
        await ws.send(json.dumps({"id": 1, "cmd": "subscribe", "params": {
            "channels": ["cfbenchmarks_value_5hz", "cfbenchmarks_value"], "index_ids": ["BRTI"]}}))
        await ws.send(json.dumps({"id": 2, "cmd": "subscribe", "params": {"channels": ["market_lifecycle_v2"]}}))
        msg_id, mkt_sid = 3, []

        async def roll():
            nonlocal msg_id
            m = await asyncio.to_thread(next_market) if not a.market else {"ticker": a.market, "close_time": None}
            if not m or m["ticker"] == st["ticker"]:
                return
            if mkt_sid:
                await ws.send(json.dumps({"id": msg_id, "cmd": "unsubscribe", "params": {"sids": mkt_sid[:]}}))
                msg_id += 1
                mkt_sid.clear()
            st.update(ticker=m["ticker"], close=iso(m["close_time"]) if m["close_time"] else None,
                      strike=m.get("floor_strike"), book=Book())
            print("market", m["ticker"], "strike", st["strike"], "closes", m["close_time"])
            await ws.send(json.dumps({"id": msg_id, "cmd": "subscribe", "params": {
                "channels": ["orderbook_delta", "ticker", "trade"], "market_ticker": m["ticker"]}}))
            st["book_sub_id"] = msg_id
            msg_id += 1

        await roll()
        next_print = time.time() + 1
        while time.time() < st["end"]:
            if st["close"] and time.time() > st["close"] + 2:
                await roll()
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=0.25)
            except asyncio.TimeoutError:
                raw = None
            now = time.time()
            if raw is not None:
                m = json.loads(raw)
                t, body = m.get("type"), m.get("msg", {})
                st["counts"][t] = st["counts"].get(t, 0) + 1
                if log:
                    log.write(json.dumps({"recv": now, **m}) + "\n")
                if a.raw:
                    print(f"{now:.3f}", raw[:400])
                if t == "subscribed" and m.get("id") == st.get("book_sub_id"):
                    mkt_sid.append(body.get("sid"))
                elif t == "error":
                    print("ERROR", body)
                elif t == "cfbenchmarks_value_5hz" and body.get("index_id") == "BRTI":
                    st["brti5"] = float(body["value_usd"])
                    st["cf_lat"] = now * 1000 - body["source_ts_ms"]
                elif t == "cfbenchmarks_value" and body.get("index_id") == "BRTI":
                    st["avg60"] = (body.get("avg_60s_data") or {}).get("value")
                elif t == "orderbook_snapshot" and body.get("market_ticker") == st["ticker"]:
                    st["book"].snapshot(body)
                elif t == "orderbook_delta" and body.get("market_ticker") == st["ticker"]:
                    st["book"].delta(body)
                elif t == "trade" and body.get("market_ticker") == st["ticker"]:
                    st["last_trade"] = body
            if now >= next_print:
                next_print = now + 1
                yb, ybq, ya, yaq = st["book"].top() if st["book"] else (None,) * 4
                lt = st.get("last_trade") or {}
                print(f"{time.strftime('%H:%M:%S')} BRTI {st.get('brti5')} avg60 {st.get('avg60')} "
                      f"cf->us {st.get('cf_lat', 0):.0f}ms | {st['ticker']} YES {yb}x{ybq} / {ya}x{yaq} "
                      f"last {lt.get('yes_price_dollars')} x{lt.get('count_fp')}")


async def main(a):
    key_id, key = load_key()
    log = open(a.log, "a", buffering=1) if a.log else None
    st = {"end": time.time() + a.seconds if a.seconds else float("inf"), "counts": {},
          "ticker": None, "close": None, "strike": None, "book": None}
    while time.time() < st["end"]:
        try:
            await run(a, key_id, key, log, st)
        except (websockets.exceptions.WebSocketException, OSError) as e:
            print("reconnecting after", repr(e))
            st["ticker"] = None
            await asyncio.sleep(1)
    print("message counts:", st["counts"])


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--seconds", type=float, default=0, help="0 = run until stopped")
    ap.add_argument("--log")
    ap.add_argument("--market", help="a fixed market ticker instead of the open KXBTC15M one")
    ap.add_argument("--raw", action="store_true", help="print every message")
    try:
        asyncio.run(main(ap.parse_args()))
    except KeyboardInterrupt:
        pass
