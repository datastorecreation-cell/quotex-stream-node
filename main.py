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
BATCH_SIZE = 5
ROTATION_INTERVAL_SEC = 1800   # 30-minute round-robin rotation
PAYOUT_POLL_INTERVAL_SEC = 60  # Polls /v1/symbols every 60s (~1,440 req/day)

# Mirror of SQL-verified toxic trap pairs from index.ts so zero stream slots are wasted
BLOCKED_PAIRS = {
    "BCHUSD_otc",
    "ETCUSD_otc",
    "EURNZD_otc",
    "EURUSD_otc",
    "USDMXN_otc",
    "CADCHF_otc",
    "USDEGP_otc",
    "NZDCAD_otc",
    "USDPKR_otc",
    "AUDJPY_otc",
    "GBPAUD_otc",
    # Added 21 Dec 4-Day SQL Audit (synced with index.ts):
    "NZDCHF_otc",  # 16.7% (2W/10L)
    "BNBUSD_otc",  # 30.0% (6W/14L)
    "ATOUSD_otc",  # 30.0% (3W/7L)
    "USDBDT_otc",  # 33.3% (5W/10L)
    "SOLUSD_otc",  # 34.8% (8W/15L)
    "USDARS_otc",  # 38.1% (8W/13L)
}

ROTATION_INDEX = 0
CLEAN_POOL_SIZE = 0
STREAM_START_TS = 0.0


def safe_int_payout(raw_val, default: int = 0) -> int:
    """Safely converts OTCharts payout values to int, handling None/null."""
    if raw_val is None:
        return default
    try:
        return int(raw_val)
    except (TypeError, ValueError):
        return default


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


async def fetch_next_clean_batch(client: httpx.AsyncClient, headers: dict) -> list[dict]:
    """Fetches open Quotex OTC pairs >=85%, excludes BLOCKED_PAIRS, and returns the next 5-pair round-robin batch."""
    global ROTATION_INDEX, CLEAN_POOL_SIZE

    sym_res = await client.get("https://otcharts.com/v1/symbols?venue=quotex", headers=headers)
    if sym_res.status_code != 200:
        print(f"Symbols fetch failed: HTTP {sym_res.status_code} - {sym_res.text}")
        return []

    data = sym_res.json()
    symbols = data.get("symbols", data) if isinstance(data, dict) else data
    otc_pairs = [
        s for s in symbols
        if s.get("symbol", "").endswith("_otc")
        and s.get("symbol", "") not in BLOCKED_PAIRS
        and s.get("open", True)
        and safe_int_payout(s.get("payout"), 0) >= MIN_PAYOUT_THRESHOLD
    ]
    otc_pairs.sort(key=lambda x: (-safe_int_payout(x.get("payout"), 0), x.get("symbol", "")))

    CLEAN_POOL_SIZE = len(otc_pairs)
    if CLEAN_POOL_SIZE == 0:
        return []

    if CLEAN_POOL_SIZE <= BATCH_SIZE:
        ROTATION_INDEX = 0
        return otc_pairs

    start = ROTATION_INDEX % CLEAN_POOL_SIZE
    batch = [otc_pairs[(start + offset) % CLEAN_POOL_SIZE] for offset in range(BATCH_SIZE)]
    ROTATION_INDEX = (start + BATCH_SIZE) % CLEAN_POOL_SIZE
    return batch


async def refresh_payouts_and_watchdog_loop():
    """Refreshes payouts every 60s, safely ignoring null payout entries."""
    headers = {"Authorization": f"Bearer {API_KEY}"}
    while True:
        await asyncio.sleep(PAYOUT_POLL_INTERVAL_SEC)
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
                        raw_payout = s.get("payout")
                        if sym_id and raw_payout is not None:
                            PAIR_PAYOUTS[sym_id] = safe_int_payout(raw_payout, PAIR_PAYOUTS.get(sym_id, 85))
        except Exception as e:
            print(f"Payout refresh warning: {e}")


async def stream_engine():
    global ACTIVE_PAIRS, STREAM_START_TS
    headers = {"Authorization": f"Bearer {API_KEY}"}

    while True:
        try:
            if not API_KEY:
                print("OTCHARTS_API_KEY missing. Retrying in 10s...")
                await asyncio.sleep(10)
                continue

            async with httpx.AsyncClient(timeout=15.0) as client:
                batch = await fetch_next_clean_batch(client, headers)
                if not batch:
                    print("No clean >=85% OTC pairs available. Retrying in 15s...")
                    await asyncio.sleep(15)
                    continue

                CANDLE_STORE.clear()
                CURRENT_CANDLES.clear()
                LAST_TICK_TS.clear()

                ACTIVE_PAIRS = [p["symbol"] for p in batch]
                now_ts = time.time()
                STREAM_START_TS = now_ts
                for p in batch:
                    PAIR_PAYOUTS[p["symbol"]] = safe_int_payout(p.get("payout"), 88)
                    LAST_TICK_TS[p["symbol"]] = now_ts

                print(
                    f"Clean Round-Robin Batch ({len(ACTIVE_PAIRS)}/{CLEAN_POOL_SIZE} eligible): "
                    f"{[(p['symbol'], safe_int_payout(p.get('payout'), 0)) for p in batch]}"
                )

                for p in batch:
                    s_id = p["symbol"]
                    payout_val = safe_int_payout(p.get("payout"), 88)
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

                        if (now_ts - STREAM_START_TS) >= ROTATION_INTERVAL_SEC:
                            print("30-minute rotation reached — rotating to next clean 5-pair batch...")
                            break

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
    remaining_sec = max(0, round(ROTATION_INTERVAL_SEC - (now_ts - STREAM_START_TS))) if STREAM_START_TS else ROTATION_INTERVAL_SEC
    return {
        "status": "ok",
        "provider": "OTCharts Live Stream (Clean Round-Robin v4 + 60s Poll)",
        "clean_pool_size": CLEAN_POOL_SIZE,
        "payout_poll_sec": PAYOUT_POLL_INTERVAL_SEC,
        "active_pairs": ACTIVE_PAIRS,
        "next_rotation_in_sec": remaining_sec,
        "payouts": {s: PAIR_PAYOUTS.get(s) for s in ACTIVE_PAIRS},
        "tick_age_sec": tick_ages,
    }
