import asyncio
import json
import os
import time
from fastapi import FastAPI
import httpx
from httpx_sse import aconnect_sse

app = FastAPI()

CANDLE_STORE = {}
CURRENT_CANDLES = {}
ACTIVE_PAIRS = []
PAIR_PAYOUTS = {}

API_KEY = os.getenv("OTCHARTS_API_KEY", "").strip()

def update_candle(symbol: str, price: float, ts: float, tf: int = 60):
    """Aggregates live tick stream into clean closed OHLC candles (tf=60 for 1m, 300 for 5m)."""
    candle_time = (int(ts) // tf) * tf
    payout = PAIR_PAYOUTS.get(symbol, 88)

    if symbol not in CURRENT_CANDLES or CURRENT_CANDLES[symbol]["time"] != candle_time:
        if symbol in CURRENT_CANDLES:
            if symbol not in CANDLE_STORE:
                CANDLE_STORE[symbol] = []
            CANDLE_STORE[symbol].append(CURRENT_CANDLES[symbol])
            if len(CANDLE_STORE[symbol]) > 50:
                CANDLE_STORE[symbol] = CANDLE_STORE[symbol][-50:]

        CURRENT_CANDLES[symbol] = {
            "time": candle_time,
            "open": price,
            "high": price,
            "low": price,
            "close": price,
            "payout": payout,
        }
    else:
        c = CURRENT_CANDLES[symbol]
        c["high"] = max(c["high"], price)
        c["low"] = min(c["low"], price)
        c["close"] = price
        c["payout"] = payout

async def refresh_payouts_loop(headers: dict):
    """Periodically updates live payout percentages without interrupting the SSE stream."""
    while True:
        await asyncio.sleep(300)  # Refresh payouts every 5 minutes
        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                res = await client.get("https://otcharts.com/v1/symbols?venue=quotex", headers=headers)
                if res.status_code == 200:
                    data = res.json()
                    symbols = data.get("symbols", data) if isinstance(data, dict) else data
                    for s in symbols:
                        sym_id = s.get("symbol")
                        if sym_id:
                            PAIR_PAYOUTS[sym_id] = s.get("payout", 85)
        except Exception as e:
            print(f"Payout refresh warning: {e}")

async def stream_engine():
    headers = {"Authorization": f"Bearer {API_KEY}"}
    asyncio.create_task(refresh_payouts_loop(headers))

    while True:
        try:
            if not API_KEY:
                print("OTCHARTS_API_KEY missing. Retrying in 10s...")
                await asyncio.sleep(10)
                continue

            async with httpx.AsyncClient(timeout=15.0) as client:
                # 1. Discover top 5 highest-payout open Quotex OTC pairs
                sym_res = await client.get("https://otcharts.com/v1/symbols?venue=quotex", headers=headers)
                if sym_res.status_code == 200:
                    data = sym_res.json()
                    symbols = data.get("symbols", data) if isinstance(data, dict) else data
                    otc_pairs = [
                        s for s in symbols
                        if s.get("symbol", "").endswith("_otc") and s.get("open", True)
                    ]
                    otc_pairs.sort(key=lambda x: x.get("payout", 0), reverse=True)
                    top_5 = otc_pairs[:5]

                    global ACTIVE_PAIRS
                    ACTIVE_PAIRS = [p["symbol"] for p in top_5]
                    for p in top_5:
                        PAIR_PAYOUTS[p["symbol"]] = p.get("payout", 88)

                    print(f"Top 5 Payout OTC Pairs: {[(p['symbol'], p.get('payout')) for p in top_5]}")

                    # 2. Preload 50 closed historical 1m bars per pair
                    for p in top_5:
                        s_id = p["symbol"]
                        payout_val = p.get("payout", 88)
                        c_res = await client.get(
                            f"https://otcharts.com/v1/candles?venue=quotex&symbol={s_id}&tf=60&limit=50",
                            headers=headers,
                        )
                        if c_res.status_code == 200:
                            bars = c_res.json().get("candles", [])
                            CANDLE_STORE[s_id] = [
                                {
                                    "time": b.get("time"),
                                    "open": float(b.get("open")),
                                    "high": float(b.get("high")),
                                    "low": float(b.get("low")),
                                    "close": float(b.get("close")),
                                    "payout": payout_val,
                                }
                                for b in bars
                            ]
                            print(f"Preloaded {len(CANDLE_STORE[s_id])} bars for {s_id} ({payout_val}%)")
                else:
                    print(f"Symbols fetch failed: HTTP {sym_res.status_code} - {sym_res.text}")
                    await asyncio.sleep(10)
                    continue

            # 3. Open 1 persistent multi-pair SSE stream (up to 5 instruments)
            stream_symbols = ",".join(ACTIVE_PAIRS)
            stream_url = f"https://otcharts.com/v1/stream?venue=quotex&symbol={stream_symbols}"

            print(f"Connecting multi-pair SSE stream: {stream_symbols}...")
            async with httpx.AsyncClient(timeout=None) as client:
                async with aconnect_sse(client, "GET", stream_url, headers=headers) as event_source:
                    print("Live Quotex OTC multi-pair stream connected!")
                    async for sse in event_source.aiter_sse():
                        if sse.data:
                            data = json.loads(sse.data)
                            price = float(data.get("price", 0.0))
                            sym = data.get("symbol")
                            if sym and price > 0:
                                update_candle(sym, price, time.time(), tf=60)

        except Exception as e:
            print(f"Stream interrupted: {e}. Reconnecting in 5s...")
            await asyncio.sleep(5)

@app.on_event("startup")
async def startup():
    asyncio.create_task(stream_engine())

@app.get("/candles")
def get_candles():
    return CANDLE_STORE

@app.get("/")
def health():
    return {
        "status": "ok",
        "provider": "OTCharts Lite Live Stream",
        "active_pairs": ACTIVE_PAIRS,
        "payouts": PAIR_PAYOUTS,
    }
