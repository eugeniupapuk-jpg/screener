import asyncio
import json
import time
from collections import deque
from typing import Dict, List, Any
import httpx
import websockets
from fastapi import FastAPI, Query
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI()
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

BYBIT_REST = "https://api." + "bybit.com"
BYBIT_WS = "wss://stream." + "bybit.com" + "/v5/public/linear"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
}

market_state: Dict[str, Dict[str, Any]] = {}
orderbooks: Dict[str, Dict[str, Dict[float, float]]] = {}
wall_timers: Dict[str, Dict[str, Dict[str, Dict[str, float]]]] = {}
spoof_history: Dict[str, List[Dict[str, Any]]] = {}
kline_history: Dict[str, deque] = {}
oi_history: Dict[str, deque] = {}
sec_candles: Dict[str, Dict[int, Dict[int, Dict[str, float]]]] = {}
trade_watchers: Dict[str, float] = {}

BAD_PREFIXES = (
    "XAG", "XAU", "CL", "BZ", "NG", "SOXL", "SOXS", "QQQ", "SPY", "IWM", "TLT", "GLD", "SLV",
    "HOOD", "MARA", "RIOT", "XYZ", "AMD", "AAPL", "AMZN", "ARM", "ASML", "AVGO", "BABA",
    "ADBE", "AMAT", "NVDA", "TSLA", "META", "MSFT", "GOOGL", "NFLX", "COIN", "MSTR",
    "PLTR", "INTC", "QCOM", "MU", "ORCL", "CRM", "UBER", "DIS", "PYPL", "SQ", "SHOP",
    "SNOW", "BA", "CAT", "GE", "JPM", "V", "MA", "WMT", "KO", "PEP", "MCD", "NKE",
    "XOM", "CVX", "PFE", "JNJ", "UNH", "LLY", "USDC", "FDUSD", "USDE", "TUSD", "BUSD",
    "EUR", "RLUSD", "USD1", "USDP", "DAI", "PAXG", "XAUT", "AEUR", "EURI",    "EUR", "RLUSD", "USD1", "USDP", "DAI", "PAXG", "XAUT", "AEUR", "EURI",
    "SPCX", "EWY", "SNDK", "SKHYNIX"

)

def is_valid_coin(sym: str) -> bool:
    return (
        sym.endswith("USDT")
        and "-" not in sym
        and "_" not in sym
        and not any(sym.startswith(b) for b in BAD_PREFIXES)
    )

async def get_bybit_top_symbols() -> List[str]:
    try:
        async with httpx.AsyncClient(timeout=12.0, headers=HEADERS) as c:
            r = await c.get(f"{BYBIT_REST}/v5/market/tickers", params={"category": "linear"})
            lst = r.json().get("result", {}).get("list", [])
            coins = [
                x for x in lst
                if is_valid_coin(x.get("symbol", ""))
                and float(x.get("turnover24h", 0)) >= 500_000
            ]
            coins.sort(key=lambda x: float(x.get("turnover24h", 0)), reverse=True)
            return [x["symbol"] for x in coins]
    except Exception as e:
        print("Bybit list error:", e)
        return []

def update_local_book(key: str, book_type: str, bids: List[List[str]], asks: List[List[str]]):
    if key not in orderbooks or book_type == "snapshot":
        orderbooks[key] = {"b": {}, "a": {}}
    book = orderbooks[key]
    for p_s, q_s in bids:
        p, q = float(p_s), float(q_s)
        if q == 0:
            book["b"].pop(p, None)
        else:
            book["b"][p] = q
    for p_s, q_s in asks:
        p, q = float(p_s), float(q_s)
        if q == 0:
            book["a"].pop(p, None)
        else:
            book["a"][p] = q
    if len(book["b"]) > 220:
        for p in sorted(book["b"].keys())[:-200]:
            book["b"].pop(p, None)
    if len(book["a"]) > 220:
        for p in sorted(book["a"].keys())[200:]:
            book["a"].pop(p, None)

def update_1m_candle(key: str, ts: int, high: float, low: float, close: float, turnover: float):
    dq = kline_history.setdefault(key, deque(maxlen=60))
    item = {"ts": ts, "high": high, "low": low, "close": close, "turnover": turnover}
    if dq and dq[-1]["ts"] == ts:
        dq[-1] = item
    else:
        dq.append(item)

def calc_metrics(key: str, price: float) -> Dict[str, float]:
    dq = kline_history.get(key)
    if not dq or len(dq) < 2 or price <= 0:
        return {"vol_idx_1m": 0.0, "vol_idx_5m": 0.0, "natr": 0.0}
    cs = list(dq)
    v1 = cs[-1]["turnover"]
    v5 = sum(x["turnover"] for x in cs[-5:])
    vols = sorted(x["turnover"] for x in cs)
    base_vol = vols[len(vols) // 2]
    if base_vol <= 0:
        base_vol = sum(vols) / len(vols)
    vi1 = round(v1 / base_vol, 2) if base_vol > 0 else 0.0
    vi5 = round((v5 / min(5, len(cs))) / base_vol, 2) if base_vol > 0 else 0.0
    trs = [
        max(
            cs[i]["high"] - cs[i]["low"],
            abs(cs[i]["high"] - cs[i - 1]["close"]),
            abs(cs[i]["low"] - cs[i - 1]["close"]),
        )
        for i in range(1, len(cs))
    ]
    atr = sum(trs[-20:]) / len(trs[-20:]) if trs else 0.0
    natr = round((atr / price) * 100 * 10, 2)
    return {"vol_idx_1m": vi1, "vol_idx_5m": vi5, "natr": natr}
async def bybit_worker(chunks: List[str], wid: int):
    topics = [t for s in chunks for t in (f"tickers.{s}", f"orderbook.200.{s}", f"kline.1.{s}")]
    while True:
        try:
            async with websockets.connect(BYBIT_WS, ping_interval=20, ping_timeout=None, max_size=None) as ws:
                for i in range(0, len(topics), 20):
                    await ws.send(json.dumps({"op": "subscribe", "args": topics[i:i + 20]}))
                    await asyncio.sleep(0.05)
                print(f"[Bybit {wid}] Online ({len(chunks)} coins)")
                async for raw in ws:
                    msg = json.loads(raw)
                    topic = msg.get("topic", "")
                    if not topic:
                        continue
                    if topic.startswith("tickers."):
                        sym = topic.split(".")[1]
                        key = f"{sym}:BY"
                        d = msg.get("data", {})
                        st = market_state.setdefault(
                            key,
                            {
                                "symbol": key,
                                "exchange": "BYBIT",
                                "raw_symbol": sym,
                                "price": 0,
                                "pct24h": 0,
                                "turnover24h": 0,
                                "funding": 0,
                                "oi_usd": 0,
                            },
                        )
                        if "lastPrice" in d:
                            st["price"] = float(d["lastPrice"])
                        if "price24hPcnt" in d:
                            st["pct24h"] = round(float(d["price24hPcnt"]) * 100, 2)
                        if "turnover24h" in d:
                            st["turnover24h"] = float(d["turnover24h"])
                        if "fundingRate" in d:
                            st["funding"] = round(float(d["fundingRate"]) * 100, 4)
                        if "openInterestValue" in d:
                            st["oi_usd"] = float(d["openInterestValue"])
                    elif topic.startswith("orderbook.200."):
                        sym = topic.split(".")[2]
                        d = msg.get("data", {})
                        update_local_book(f"{sym}:BY", msg.get("type", "delta"), d.get("b", []), d.get("a", []))
                    elif topic.startswith("kline.1."):
                        sym = topic.split(".")[2]
                        for c in msg.get("data", []):
                            update_1m_candle(
                                f"{sym}:BY",
                                int(c["start"]),
                                float(c["high"]),
                                float(c["low"]),
                                float(c["close"]),
                                float(c["turnover"]),
                            )
        except Exception as e:
            print(f"[Bybit {wid}] Reconnecting: {e}")
            await asyncio.sleep(3)
def analyze_symbol(key: str, btc_pct: float = 0.0):
    st = market_state.get(key)
    book = orderbooks.get(key)
    if not st or not book:
        return
    price = st.get("price", 0.0)
    if price <= 0:
        return

    now = time.time()
    timers = wall_timers.setdefault(key, {"b": {}, "a": {}})
    spoofs = spoof_history.setdefault(key, [])
    spoofs[:] = [s for s in spoofs if now - s["ts"] <= 60.0]

    raw_bids = sorted(book["b"].items(), key=lambda x: x[0], reverse=True)
    raw_asks = sorted(book["a"].items(), key=lambda x: x[0])

    bids_all = []
    for p, q in raw_bids:
        dist = round(((price - p) / price) * 100, 2)
        if dist > 5.0:
            break
        bids_all.append((p, q, p * q, max(0.0, dist)))

    asks_all = []
    for p, q in raw_asks:
        dist = round(((p - price) / price) * 100, 2)
        if dist > 5.0:
            break
        asks_all.append((p, q, p * q, max(0.0, dist)))

    all_usds = sorted([x[2] for x in bids_all] + [x[2] for x in asks_all])
    bg_vol = all_usds[len(all_usds) // 2] if all_usds else 1.0
    if bg_vol <= 0:
        bg_vol = 1.0

    def process_side(levels_all: list, side_key: str, side_name: str):
        active_prices = set()
        top_list = []
        side_timers = timers[side_key]

        for p, q, usd, dist in levels_all:
            if usd >= 25_000:
                p_str = str(p)
                active_prices.add(p_str)
                if p_str not in side_timers:
                    side_timers[p_str] = {"t0": now, "max_usd": usd, "last_usd": usd}
                else:
                    if usd > side_timers[p_str]["max_usd"]:
                        side_timers[p_str]["max_usd"] = usd
                    side_timers[p_str]["last_usd"] = usd

                info = side_timers[p_str]
                life = int(now - info["t0"])
                bg = round(usd / bg_vol, 1)
                max_u = info["max_usd"]
                eaten_pct = round(max(0.0, (1.0 - (usd / max_u)) * 100)) if max_u > 0 else 0

                top_list.append({
                    "price": p,
                    "usd": round(usd),
                    "max_usd": round(max_u),
                    "eaten_pct": eaten_pct,
                    "dist": dist,
                    "life": life,
                    "bg": bg,
                })

        for old_p_str in [k for k in side_timers.keys() if k not in active_prices]:
            old_info = side_timers.pop(old_p_str)
            old_p = float(old_p_str)
            price_passed = (side_key == "b" and price <= old_p) or (side_key == "a" and price >= old_p)
            dist_from_price = abs(old_p - price) / price * 100
            if (
                old_info["max_usd"] >= max(100_000, bg_vol * 15)
                and 1.5 <= (now - old_info["t0"]) <= 15.0
                and dist_from_price <= 1.0
                and not price_passed
            ):
                spoofs.append({
                    "side": side_name,
                    "price": old_p,
                    "usd": round(old_info["max_usd"]),
                    "ts": now,
                })

        top_list.sort(key=lambda x: x["usd"], reverse=True)
        return top_list

    bids_top = process_side(bids_all, "b", "BID")
    asks_top = process_side(asks_all, "a", "ASK")

    tot_b = sum(x[2] for x in bids_all[:40])
    tot_a = sum(x[2] for x in asks_all[:40])
    bid_pressure = round((tot_b / (tot_b + tot_a)) * 100) if (tot_b + tot_a) > 0 else 50

    best_b = bids_top[0] if bids_top else None
    best_a = asks_top[0] if asks_top else None
    if best_b and (not best_a or best_b["usd"] >= best_a["usd"]):
        wall_side, wall = "BID", best_b
    elif best_a:
        wall_side, wall = "ASK", best_a
    else:
        wall_side, wall = "BID", {"price": price, "usd": 0, "max_usd": 0, "eaten_pct": 0, "dist": 99.0, "life": 0, "bg": 0}

    dq = kline_history.get(key)
    avg_1m = (sum(x["turnover"] for x in dq) / len(dq)) if dq else 0.0
    eat_min = round(wall["usd"] / avg_1m, 1) if avg_1m > 0 and wall["usd"] > 0 else 0.0

    metrics = calc_metrics(key, price)
    st.update(metrics)
    st["vs_btc"] = round(st.get("pct24h", 0.0) - btc_pct, 2)
    st["bid_pressure"] = bid_pressure
    st["bids_top"] = bids_top[:25]
    st["asks_top"] = asks_top[:25]
    st["wall_side"] = wall_side
    st["wall_price"] = wall["price"]
    st["wall_usd"] = wall["usd"]
    st["wall_max_usd"] = wall["max_usd"]
    st["wall_eaten_pct"] = wall["eaten_pct"]
    st["wall_dist"] = wall["dist"]
    st["wall_life"] = wall["life"]
    st["wall_bg"] = wall["bg"]
    st["eat_min"] = eat_min
    st["spoof_count"] = len(spoofs)
    st["recent_spoofs"] = spoofs[-5:]

    oi_now = st.get("oi_usd", 0.0)
    oi_dq = oi_history.setdefault(key, deque(maxlen=60))
    now_min = int(now // 60)
    if oi_now > 0:
        if oi_dq and oi_dq[-1]["min"] == now_min:
            oi_dq[-1]["oi"] = oi_now
        else:
            oi_dq.append({"min": now_min, "oi": oi_now})

    oi_15m_pct = 0.0
    squeeze_score = 0
    if len(oi_dq) >= 5 and oi_dq[0]["oi"] > 0:
        idx_15 = max(0, len(oi_dq) - 15)
        oi_prev = oi_dq[idx_15]["oi"]
        if oi_prev > 0:
            oi_15m_pct = round(((oi_now - oi_prev) / oi_prev) * 100, 2)

    if dq and len(dq) >= 10:
        cs = list(dq)
        range_5m = max(x["high"] for x in cs[-5:]) - min(x["low"] for x in cs[-5:])
        avg_range_1m = sum(x["high"] - x["low"] for x in cs) / len(cs)
        compression = max(0.0, min(1.0, 1.0 - (range_5m / max(avg_range_1m * 5, 1e-8)))) * 35
        oi_score = max(0.0, min(1.0, oi_15m_pct / 2.5)) * 40
        funding_score = min(1.0, abs(st.get("funding", 0.0)) / 0.04) * 25
        squeeze_score = round(compression + oi_score + funding_score)

    st["oi_15m_pct"] = oi_15m_pct
    st["squeeze_score"] = squeeze_score



async def analyzer_loop():
    while True:
        keys = list(market_state.keys())
        btc_pct = market_state.get("BTCUSDT:BY", {}).get("pct24h", 0.0)
        for i in range(0, len(keys), 60):
            for key in keys[i:i + 60]:
                analyze_symbol(key, btc_pct)
            await asyncio.sleep(0.15)
        await asyncio.sleep(0.8)

@app.on_event("startup")
async def preload_market_history(symbols: List[str]):
    sem = asyncio.Semaphore(12)
    async with httpx.AsyncClient(timeout=8.0, headers=HEADERS) as client:
        async def fetch_coin_hist(sym: str):
            async with sem:
                key = f"{sym}:BY"
                try:
                    # 1. Загружаем 60 последних 1-минутных свечей для NATR, VolIdx и Squeeze
                    rk = await client.get(
                        f"{BYBIT_REST}/v5/market/kline",
                        params={"category": "linear", "symbol": sym, "interval": "1", "limit": 60},
                    )
                    for c in reversed(rk.json().get("result", {}).get("list", [])):
                        update_1m_candle(
                            key,
                            int(c[0]),
                            float(c[2]),
                            float(c[3]),
                            float(c[4]),
                            float(c[6]),
                        )

                    # 2. Загружаем историю Открытого Интереса (5m интервал) для мгновенного расчета ОИ 15m
                    ro = await client.get(
                        f"{BYBIT_REST}/v5/market/open-interest",
                        params={"category": "linear", "symbol": sym, "intervalTime": "5min", "limit": 12},
                    )
                    oi_list = ro.json().get("result", {}).get("list", [])
                    if oi_list:
                        oi_dq = oi_history.setdefault(key, deque(maxlen=60))
                        for item in reversed(oi_list):
                            ts_min = int(item["timestamp"]) // 60000
                            oi_val = float(item["openInterest"])
                            # Если цена уже известна, переводим контракты в USD, иначе берем как базу пропорции
                            px = market_state.get(key, {}).get("price", 1.0) or 1.0
                            oi_dq.append({"min": ts_min, "oi": oi_val * px})
                except Exception:
                    pass

        await asyncio.gather(*(fetch_coin_hist(s) for s in symbols[:150]))
        print("[Preload] Market history loaded for top 150 coins")

@app.on_event("startup")
async def startup_event():
    bybit_syms = await get_bybit_top_symbols()
    print(f"Loaded: Bybit={len(bybit_syms)}")
    asyncio.create_task(preload_market_history(bybit_syms))
    for idx in range(0, len(bybit_syms), 30):
        asyncio.create_task(bybit_worker(bybit_syms[idx:idx + 30], idx // 30 + 1))
    asyncio.create_task(analyzer_loop())

def add_trade_to_sec(raw_sym: str, ts_ms: int, price: float, qty: float):
    if price <= 0:
        return
    ts_sec = ts_ms // 1000
    usd_vol = price * qty
    sym_store = sec_candles.setdefault(raw_sym, {15: {}, 30: {}})
    for sec in (15, 30):
        bucket = (ts_sec // sec) * sec
        bars = sym_store[sec]
        if bucket not in bars:
            bars[bucket] = {
                "time": bucket,
                "open": price,
                "high": price,
                "low": price,
                "close": price,
                "volume": usd_vol,
            }
            if len(bars) > 1000:
                oldest = min(bars.keys())
                bars.pop(oldest, None)
        else:
            b = bars[bucket]
            if price > b["high"]:
                b["high"] = price
            if price < b["low"]:
                b["low"] = price
            b["close"] = price
            b["volume"] += usd_vol

async def trade_stream_worker(raw_sym: str):
    try:
        async with httpx.AsyncClient(timeout=6.0, headers=HEADERS) as client:
            kr = await client.get(
                f"{BYBIT_REST}/v5/market/kline",
                params={"category": "linear", "symbol": raw_sym, "interval": "1", "limit": 240},
            )
            k_list = kr.json().get("result", {}).get("list", [])
            sym_store = sec_candles.setdefault(raw_sym, {15: {}, 30: {}})
            for k in reversed(k_list):
                t0 = int(k[0]) // 1000
                o, h, l, c, vol = float(k[1]), float(k[2]), float(k[3]), float(k[4]), float(k[6])
                for sec in (15, 30):
                    steps = 60 // sec
                    for s_idx in range(steps):
                        b_ts = t0 + s_idx * sec
                        p1 = o + (c - o) * (s_idx / steps)
                        p2 = o + (c - o) * ((s_idx + 1) / steps)
                        sym_store[sec][b_ts] = {
                            "time": b_ts,
                            "open": p1,
                            "high": max(p1, p2, h if s_idx == steps // 2 else max(p1, p2)),
                            "low": min(p1, p2, l if s_idx == steps // 2 else min(p1, p2)),
                            "close": p2,
                            "volume": vol / steps,
                        }

            r = await client.get(
                f"{BYBIT_REST}/v5/market/recent-trade",
                params={"category": "linear", "symbol": raw_sym, "limit": 1000},
            )
            trades = r.json().get("result", {}).get("list", [])
            if trades:
                first_trade_sec = int(trades[-1]["time"]) // 1000
                for sec in (15, 30):
                    cut = (first_trade_sec // sec) * sec
                    for ts_key in [x for x in sym_store[sec].keys() if x >= cut]:
                        sym_store[sec].pop(ts_key, None)
            for t in reversed(trades):
                add_trade_to_sec(raw_sym, int(t["time"]), float(t["price"]), float(t["size"]))
    except Exception as e:
        print(f"[Trades init {raw_sym}] error:", e)

    while time.time() - trade_watchers.get(raw_sym, 0) < 600:
        try:
            async with websockets.connect(BYBIT_WS, ping_interval=20, ping_timeout=None) as ws:
                await ws.send(json.dumps({"op": "subscribe", "args": [f"publicTrade.{raw_sym}"]}))
                async for raw in ws:
                    if time.time() - trade_watchers.get(raw_sym, 0) >= 600:
                        return
                    msg = json.loads(raw)
                    if msg.get("topic", "").startswith("publicTrade."):
                        for t in msg.get("data", []):
                            add_trade_to_sec(raw_sym, int(t["T"]), float(t["p"]), float(t["v"]))
        except Exception:
            await asyncio.sleep(2)
    trade_watchers.pop(raw_sym, None)

@app.get("/", response_class=HTMLResponse)
async def index():
    with open("index.html", "r", encoding="utf-8") as f:
        return f.read()

@app.get("/api/screener")
async def get_screener(sym: str = Query("BTCUSDT:BY"), lead: str = Query("BTCUSDT:BY")):
    active_books = {sym, lead}
    items = []
    for k, v in market_state.items():
        if v.get("price", 0) <= 0 or "wall_usd" not in v or v.get("turnover24h", 0) < 500_000:
            continue
        if k in active_books:
            items.append(v)
        else:
            slim = {fk: fv for fk, fv in v.items() if fk not in ("bids_top", "asks_top", "recent_spoofs")}

            items.append(slim)
    return JSONResponse({"count": len(items), "items": items})

@app.get("/api/klines")
async def get_klines(symbol: str = Query("BTCUSDT:BY"), interval: str = Query("5"), limit: int = Query(1000)):
    raw_sym = symbol.replace(":BY", "")
    if interval in ("15s", "30s"):
        sec = 15 if interval == "15s" else 30
        need_start = raw_sym not in trade_watchers
        trade_watchers[raw_sym] = time.time()
        if need_start:
            asyncio.create_task(trade_stream_worker(raw_sym))
            await asyncio.sleep(0.6)
        bars_dict = sec_candles.get(raw_sym, {}).get(sec, {})
        candles = [bars_dict[k] for k in sorted(bars_dict.keys())]
        return JSONResponse({"symbol": symbol, "candles": candles})

    async with httpx.AsyncClient(timeout=5.0, headers=HEADERS) as client:
        resp = await client.get(
            f"{BYBIT_REST}/v5/market/kline",
            params={"category": "linear", "symbol": raw_sym, "interval": interval, "limit": 1000},
        )
        raw = resp.json().get("result", {}).get("list", [])
        candles = [
            {
                "time": int(r[0]) // 1000,
                "open": float(r[1]),
                "high": float(r[2]),
                "low": float(r[3]),
                "close": float(r[4]),
                "volume": float(r[6]),
            }
            for r in reversed(raw)
        ]
        return JSONResponse({"symbol": symbol, "candles": candles})

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8005)
