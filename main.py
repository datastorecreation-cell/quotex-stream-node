import asyncio
import json
import os
import time
from fastapi import FastAPI
import httpx
from httpx_sse import aconnect_sse

app = FastAPI()

CANDLE_STORE: dict[str, list[dict]] = {}
CURRENT_CANDLES: dict[str, dict] = {}
LAST_TICK_TS: dict[str, float] = {}
ACTIVE_PAIRS: list[str] = []
PAIR_PAYOUTS: dict[str, int] = {}

API_KEY = os.getenv("OTCHARTS_API_KEY", "").strip()
STALE_TICK_LIMIT_SEC = 90
MIN_PAYOUT_THRESHOLD = 85

def update_candle(symbol: str, price: float, ts: float, tf: int = 60):
    """Aggregates live tick stream into clean closed OHLC candles (tf=60 for 1m)."""
    candle_time = (int(ts) // tf) * tf
    payout = PAIR_PAYOUTS.get(symbol, 88)
    LAST_TICK_TS[symbol] = ts

    if symbol not in CURRENT_CANDLES or CURRENT_CANDLES[symbol]["time"] != candle_time:
        if symbol in CURRENT_CANDLES:
            CANDLE_STORE.setdefault(symbol, []).append(CURRENT_CANDLES[symbol])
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

async def fetch_top_otc_pairs(client: httpx.AsyncClient, headers: dict) -> list[dict]:
    """Fetches open Quotex OTC pairs paying >= 85%, sorted by highest payout."""
    sym_res = await client.get("https://otcharts.com/v1/symbols?venue=quotex", headers=headers)
    if sym_res.status_code != 200:
        print(f"Symbols fetch failed: HTTP {sym_res.status_code} - {sym_res.text}")
        return []

    data = sym_res.json()
    symbols = data.get("symbols", data) if isinstance(data, dict) else data
    otc_pairs = [
        s for s in symbols
        if s.get("symbol", "").endswith("_otc")
        and s.get("open", True)
        and int(s.get("payout", 0)) >= MIN_PAYOUT_THRESHOLD
    ]
    otc_pairs.sort(key=lambda x: int(x.get("payout", 0)), reverse=True)
    return otc_pairs[:5]

async def refresh_payouts_and_watchdog_loop():
    """Single background loop: refreshes payouts every 3m and triggers reconnect if pairs go stale or drop <85%."""
    headers = {"Authorization": f"Bearer {API_KEY}"}
    while True:
        await asyncio.sleep(180)
        if not API_KEY or not ACTIVE_PAIRS:
            continue
        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                res = await client.get("https://otcharts.com/v1/symbols?venue=quotex", headers=headers)
                if res.status_code == 200:
                    data = res.json()
                    symbols = data.get("symbols", data) if isinstance(data, dict) else data
                    for s in symbols:
                        sym_id = s.get("symbol")
                        if sym_id:
                            PAIR_PAYOUTS[sym_id] = int(s.get("payout", 85))
        except Exception as e:
            print(f"Payout refresh warning: {e}")

async def stream_engine():
    global ACTIVE_PAIRS
    headers = {"Authorization": f"Bearer {API_KEY}"}

    while True:
        try:
            if not API_KEY:
                print("OTCHARTS_API_KEY missing. Retrying in 10s...")
                await asyncio.sleep(10)
                continue

            async with httpx.AsyncClient(timeout=15.0) as client:
                top_5 = await fetch_top_otc_pairs(client, headers)
                if not top_5:
                    print("No >=85% OTC pairs available. Retrying in 15s...")
                    await asyncio.sleep(15)
                    continue

                # Reset stale buffers on fresh stream start
                CANDLE_STORE.clear()
                CURRENT_CANDLES.clear()
                LAST_TICK_TS.clear()

                ACTIVE_PAIRS = [p["symbol"] for p in top_5]
                now_ts = time.time()
                for p in top_5:
                    PAIR_PAYOUTS[p["symbol"]] = int(p.get("payout", 88))
                    LAST_TICK_TS[p["symbol"]] = now_ts

                print(f"Top 5 High-Payout OTC Pairs (>=85%): {[(p['symbol'], p.get('payout')) for p in top_5]}")

                for p in top_5:
                    s_id = p["symbol"]
                    payout_val = int(p.get("payout", 88))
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

            stream_symbols = ",".join(ACTIVE_PAIRS)
            stream_url = f"https://otcharts.com/v1/stream?venue=quotex&symbol={stream_symbols}"
            print(f"Connecting multi-pair SSE stream: {stream_symbols}...")

            async with httpx.AsyncClient(timeout=None) as client:
                async with aconnect_sse(client, "GET", stream_url, headers=headers) as event_source:
                    print("Live Quotex OTC multi-pair stream connected!")
                    async for sse in event_source.aiter_sse():
                        now_ts = time.time()

                        # Self-healing watchdog: if ANY active pair stalls > 90s or drops < 85%, reconnect & rotate
                        stale_pairs = [
                            s for s in ACTIVE_PAIRS
                            if (now_ts - LAST_TICK_TS.get(s, 0)) > STALE_TICK_LIMIT_SEC
                        ]
                        low_payout_pairs = [
                            s for s in ACTIVE_PAIRS
                            if PAIR_PAYOUTS.get(s, 88) < MIN_PAYOUT_THRESHOLD
                        ]
                        if stale_pairs or low_payout_pairs:
                            print(
                                f"Watchdog triggered reconnect | Stale: {stale_pairs} | Low Payout: {low_payout_pairs}"
                            )
                            break

                        if sse.data:
                            data = json.loads(sse.data)
                            price = float(data.get("price", 0.0))
                            sym = data.get("symbol")
                            if sym and price > 0:
                                update_candle(sym, price, now_ts, tf=60)

        except Exception as e:
            print(f"Stream interrupted: {e}. Reconnecting in 5s...")
            await asyncio.sleep(5)

@app.on_event("startup")
async def startup():
    asyncio.create_task(stream_engine())
    asyncio.create_task(refresh_payouts_and_watchdog_loop())

@app.get("/candles")
def get_candles():
    """Returns ONLY pairs whose live tick stream updated within the last 90 seconds."""
    now_ts = time.time()
    fresh_store = {}
    for sym, bars in CANDLE_STORE.items():
        if (now_ts - LAST_TICK_TS.get(sym, 0)) <= STALE_TICK_LIMIT_SEC and len(bars) >= 25:
            combined = list(bars)
            if sym in CURRENT_CANDLES:
                combined.append(CURRENT_CANDLES[sym])
            fresh_store[sym] = combined
    return fresh_store

@app.get("/")
def health():
    now_ts = time.time()
    tick_ages = {s: round(now_ts - LAST_TICK_TS.get(s, 0), 1) for s in ACTIVE_PAIRS}
    return {
        "status": "ok",
        "provider": "OTCharts Live Stream (Anti-Freeze Watchdog v2)",
        "active_pairs": ACTIVE_PAIRS,
        "payouts": {s: PAIR_PAYOUTS.get(s) for s in ACTIVE_PAIRS},
        "tick_age_sec": tick_ages,
    }
