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
BINANCE_REST = "https://fapi." + "binance.com"
BINANCE_WS = "wss://fstream." + "binance.com" + "/stream"
PAPRIKA_URL = "https://api." + "coinpaprika.com" + "/v1/tickers"




market_state: Dict[str, Dict[str, Any]] = {}
orderbooks: Dict[str, Dict[str, Dict[float, float]]] = {}
wall_timers: Dict[str, Dict[str, Dict[str, float]]] = {}
kline_history: Dict[str, deque] = {}

BAD_PREFIXES = (
    "XAG", "XAU", "SOXL", "SOXS", "QQQ", "SPY", "IWM", "TLT", "GLD", "SLV", "HOOD", "MARA", "RIOT", "XYZ", "AMD", "AAPL", "AMZN", "ARM", "ASML", "AVGO", "BABA", "ADBE", "AMAT",
    "NVDA", "TSLA", "META", "MSFT", "GOOGL", "NFLX", "COIN", "MSTR", "PLTR",
    "INTC", "QCOM", "MU", "ORCL", "CRM", "UBER", "DIS", "PYPL", "SQ", "SHOP",
    "SNOW", "BA", "CAT", "GE", "JPM", "V", "MA", "WMT", "KO", "PEP", "MCD",
    "NKE", "XOM", "CVX", "PFE", "JNJ", "UNH", "LLY"
)

FALLBACK_BN = [
    "BTCUSDT","ETHUSDT","SOLUSDT","XRPUSDT","DOGEUSDT","BNBUSDT","ADAUSDT","AVAXUSDT",
    "LINKUSDT","SUIUSDT","TRXUSDT","DOTUSDT","TONUSDT","NEARUSDT","LTCUSDT","APTUSDT",
    "UNIUSDT","1000PEPEUSDT","BCHUSDT","ATOMUSDT","ETCUSDT","FILUSDT","INJUSDT","OPUSDT",
    "ARBUSDT","AAVEUSDT","RENDERUSDT","TIAUSDT","FETUSDT","SEIUSDT","WLDUSDT","ALGOUSDT",
    "VETUSDT","HBARUSDT","ICPUSDT","STXUSDT","IMXUSDT","GRTUSDT","TAOUSDT","ONDOUSDT",
    "JUPUSDT","PYTHUSDT","WIFUSDT","1000BONKUSDT","1000FLOKIUSDT","ORDIUSDT","GALAUSDT","SANDUSDT",
    "MANAUSDT","AXSUSDT","EGLDUSDT","THETAUSDT","RUNEUSDT","FLOWUSDT","CHZUSDT","CRVUSDT",
    "LDOUSDT","MKRUSDT","SNXUSDT","COMPUSDT","DYDXUSDT","PENDLEUSDT","ENAUSDT","EIGENUSDT"
]

async def get_bybit_top_symbols() -> List[str]:
    async with httpx.AsyncClient(timeout=10.0) as c:
        r = await c.get(f"{BYBIT_REST}/v5/market/tickers", params={"category": "linear"})
        lst = r.json().get("result", {}).get("list", [])
        coins = [
            x for x in lst
            if x["symbol"].endswith("USDT")
            and "-" not in x["symbol"]
            and not any(x["symbol"].startswith(b) for b in BAD_PREFIXES)
            and float(x.get("turnover24h", 0)) >= 3_000_000
        ]
        coins.sort(key=lambda x: float(x.get("turnover24h", 0)), reverse=True)
        return [x["symbol"] for x in coins[:75]]

async def get_binance_top_symbols() -> List[str]:
    try:
        async with httpx.AsyncClient(timeout=10.0) as c:
            r = await c.get(f"{BINANCE_REST}/fapi/v1/ticker/24hr")
            data = r.json()
            if isinstance(data, list) and len(data) > 0:
                coins = [
                    x for x in data
                    if isinstance(x, dict) and x.get("symbol", "").endswith("USDT")
                    and "_" not in x.get("symbol", "")
                    and not any(x["symbol"].startswith(b) for b in BAD_PREFIXES)
                    and float(x.get("quoteVolume", 0)) >= 5_000_000
                ]
                coins.sort(key=lambda x: float(x.get("quoteVolume", 0)), reverse=True)
                for x in coins[:75]:
                    key = f"{x['symbol']}:BN"
                    market_state[key] = {
                        "symbol": key, "exchange": "BINANCE", "raw_symbol": x["symbol"],
                        "price": float(x.get("lastPrice", 0)),
                        "pct24h": round(float(x.get("priceChangePercent", 0)), 2),
                        "turnover24h": float(x.get("quoteVolume", 0)), "funding": 0.0,
                    }
                return [x["symbol"] for x in coins[:75]]
    except Exception as e:
        print("Binance direct blocked, using fallback:", e)

    try:
        async with httpx.AsyncClient(timeout=10.0) as c:
            r = await c.get(PAPRIKA_URL)
            pdata = r.json()
            res = []
            if isinstance(pdata, list):
                for item in pdata:
                    base = item.get("symbol", "").upper()
                    sym = f"1000{base}USDT" if base in ("PEPE", "BONK", "FLOKI") else f"{base}USDT"
                    q = item.get("quotes", {}).get("USD", {})
                    vol = float(q.get("volume_24h", 0))
                    if sym in FALLBACK_BN and sym not in res:
                        key = f"{sym}:BN"
                        market_state[key] = {
                            "symbol": key, "exchange": "BINANCE", "raw_symbol": sym,
                            "price": float(q.get("price", 0)),
                            "pct24h": round(float(q.get("percent_change_24h", 0)), 2),
                            "turnover24h": vol, "funding": 0.0,
                        }
                        res.append(sym)
            for sym in FALLBACK_BN:
                if sym not in res:
                    key = f"{sym}:BN"
                    market_state.setdefault(key, {
                        "symbol": key, "exchange": "BINANCE", "raw_symbol": sym,
                        "price": 0.0, "pct24h": 0.0, "turnover24h": 20_000_000.0, "funding": 0.0,
                    })
                    res.append(sym)
            return res[:75]
    except Exception as e:
        print("Fallback error:", e)
        for sym in FALLBACK_BN:
            key = f"{sym}:BN"
            market_state.setdefault(key, {
                "symbol": key, "exchange": "BINANCE", "raw_symbol": sym,
                "price": 0.0, "pct24h": 0.0, "turnover24h": 20_000_000.0, "funding": 0.0,
            })
        return FALLBACK_BN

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

def update_1m_candle(key: str, ts: int, high: float, low: float, close: float, turnover: float):
    dq = kline_history.setdefault(key, deque(maxlen=120))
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
    avg = sum(x["turnover"] for x in cs) / len(cs)
    vi1 = round(v1 / avg, 2) if avg > 0 else 0.0
    vi5 = round((v5 / min(5, len(cs))) / avg, 2) if avg > 0 else 0.0
    trs = [
        max(cs[i]["high"] - cs[i]["low"], abs(cs[i]["high"] - cs[i - 1]["close"]), abs(cs[i]["low"] - cs[i - 1]["close"]))
        for i in range(1, len(cs))
    ]
    atr = sum(trs[-30:]) / len(trs[-30:]) if trs else 0.0
    natr = round((atr / price) * 100 * 10, 2)
    return {"vol_idx_1m": vi1, "vol_idx_5m": vi5, "natr": natr}

def analyze_symbol(key: str):
    st = market_state.get(key)
    book = orderbooks.get(key)
    if not st or not book or st.get("price", 0) <= 0:
        return
    price = st["price"]
    now = time.time()
    bids_all = sorted([{"price": p, "usd": p * q} for p, q in book["b"].items() if price * 0.90 <= p < price], key=lambda x: x["usd"], reverse=True)
    asks_all = sorted([{"price": p, "usd": p * q} for p, q in book["a"].items() if price < p <= price * 1.10], key=lambda x: x["usd"], reverse=True)
    bids_top, asks_top = bids_all[:25], asks_all[:25]

    sym_timers = wall_timers.setdefault(key, {})
    active_keys = set()
    for side_name, levels in (("BID", bids_top), ("ASK", asks_top)):
        for lvl in levels:
            if lvl["usd"] >= 50_000:
                wk = f"{side_name}_{lvl['price']}"
                active_keys.add(wk)
                if wk not in sym_timers:
                    sym_timers[wk] = {"since": now, "last_seen": now}
                else:
                    sym_timers[wk]["last_seen"] = now
    for wk in list(sym_timers.keys()):
        if wk not in active_keys and (now - sym_timers[wk]["last_seen"] > 5.0):
            del sym_timers[wk]

    bb = bids_top[0] if bids_top else {"price": 0, "usd": 0}
    ba = asks_top[0] if asks_top else {"price": 0, "usd": 0}
    if bb["usd"] >= ba["usd"]:
        side, wp, wu = "BID", bb["price"], bb["usd"]
    else:
        side, wp, wu = "ASK", ba["price"], ba["usd"]
    dist = abs(price - wp) / price * 100 if wp > 0 else 999.0
    main_wk = f"{side}_{wp}"
    life = int(now - sym_timers[main_wk]["since"]) if main_wk in sym_timers else 0

    tb = sum(x["usd"] for x in bids_all)
    ta = sum(x["usd"] for x in asks_all)
    st.update(calc_metrics(key, price))
    avg_1m = (st.get("turnover24h", 0) / 1440.0) or 1.0
    st["eat_min"] = round(wu / avg_1m, 1)
    st["wall_side"], st["wall_price"], st["wall_usd"], st["wall_dist"], st["wall_life"] = side, wp, round(wu), round(dist, 2), life
    st["bid_pressure"] = round(tb / (tb + ta) * 100, 1) if (tb + ta) > 0 else 50.0
    st["bids_top"] = [
        {"price": x["price"], "usd": round(x["usd"]), "dist": round((price - x["price"]) / price * 100, 2), "life": int(now - sym_timers[f"BID_{x['price']}"]["since"]) if f"BID_{x['price']}" in sym_timers else 0}
        for x in bids_top
    ]
    st["asks_top"] = [
        {"price": x["price"], "usd": round(x["usd"]), "dist": round((x["price"] - price) / price * 100, 2), "life": int(now - sym_timers[f"ASK_{x['price']}"]["since"]) if f"ASK_{x['price']}" in sym_timers else 0}
        for x in asks_top
    ]

async def bybit_worker(chunks: List[str], wid: int):
    topics = [t for s in chunks for t in (f"tickers.{s}", f"orderbook.50.{s}", f"kline.1.{s}")]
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
                        st = market_state.setdefault(key, {"symbol": key, "exchange": "BYBIT", "raw_symbol": sym, "price": 0, "pct24h": 0, "turnover24h": 0, "funding": 0})
                        if "lastPrice" in d:
                            st["price"] = float(d["lastPrice"])
                        if "price24hPcnt" in d:
                            st["pct24h"] = round(float(d["price24hPcnt"]) * 100, 2)
                        if "turnover24h" in d:
                            st["turnover24h"] = float(d["turnover24h"])
                        if "fundingRate" in d:
                            st["funding"] = round(float(d["fundingRate"]) * 100, 4)
                    elif topic.startswith("orderbook.50."):
                        sym = topic.split(".")[2]
                        d = msg.get("data", {})
                        update_local_book(f"{sym}:BY", msg.get("type", "delta"), d.get("b", []), d.get("a", []))
                    elif topic.startswith("kline.1."):
                        sym = topic.split(".")[2]
                        for c in msg.get("data", []):
                            update_1m_candle(f"{sym}:BY", int(c["start"]), float(c["high"]), float(c["low"]), float(c["close"]), float(c["turnover"]))
        except Exception as e:
            print(f"[Bybit {wid}] Reconnecting: {e}")
            await asyncio.sleep(3)

async def binance_worker(chunks: List[str], wid: int):
    streams = []
    for s in chunks:
        sl = s.lower()
        streams.append(f"{sl}@depth20@500ms")
        streams.append(f"{sl}@kline_1m")
        streams.append(f"{sl}@markPrice@1s")
    url = f"{BINANCE_WS}?streams={'/'.join(streams)}"
    while True:
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=None, max_size=None) as ws:
                print(f"[Binance {wid}] Online ({len(chunks)} coins)")
                async for raw in ws:
                    msg = json.loads(raw)
                    stream = msg.get("stream", "")
                    d = msg.get("data", {})
                    if not stream:
                        continue
                    sym = stream.split("@")[0].upper()
                    key = f"{sym}:BN"
                    st = market_state.setdefault(key, {"symbol": key, "exchange": "BINANCE", "raw_symbol": sym, "price": 0, "pct24h": 0, "turnover24h": 0, "funding": 0})
                    if "@depth20" in stream:
                        update_local_book(key, "snapshot", d.get("b", []), d.get("a", []))
                    elif "@kline_1m" in stream:
                        k = d.get("k", {})
                        if k:
                            c_price = float(k["c"])
                            st["price"] = c_price
                            update_1m_candle(key, int(k["t"]), float(k["h"]), float(k["l"]), c_price, float(k["q"]))
                    elif "@markPrice" in stream:
                        if "r" in d:
                            st["funding"] = round(float(d["r"]) * 100, 4)
        except Exception as e:
            print(f"[Binance {wid}] Reconnecting: {e}")
            await asyncio.sleep(3)

async def binance_24h_refresher():
    while True:
        try:
            async with httpx.AsyncClient(timeout=10.0) as c:
                r = await c.get(f"{BINANCE_REST}/fapi/v1/ticker/24hr")
                data = r.json()
                if isinstance(data, list):
                    for x in data:
                        key = f"{x['symbol']}:BN"
                        if key in market_state:
                            market_state[key]["pct24h"] = round(float(x.get("priceChangePercent", 0)), 2)
                            market_state[key]["turnover24h"] = float(x.get("quoteVolume", 0))
                else:
                    r2 = await c.get(PAPRIKA_URL)
                    for item in r2.json():
                        base = item.get("symbol", "").upper()
                        sym = f"1000{base}USDT" if base in ("PEPE", "BONK", "FLOKI") else f"{base}USDT"
                        key = f"{sym}:BN"
                        q = item.get("quotes", {}).get("USD", {})
                        if key in market_state:
                            market_state[key]["pct24h"] = round(float(q.get("percent_change_24h", 0)), 2)
                            market_state[key]["turnover24h"] = float(q.get("volume_24h", 0))
        except Exception:
            pass
        await asyncio.sleep(30)

async def analyzer_loop():
    while True:
        for key in list(market_state.keys()):
            analyze_symbol(key)
        await asyncio.sleep(1.2)

@app.on_event("startup")
async def startup_event():
    bybit_syms = await get_bybit_top_symbols()
    binance_syms = await get_binance_top_symbols()
    print(f"Loaded: Bybit={len(bybit_syms)}, Binance={len(binance_syms)}")
    for idx in range(0, len(bybit_syms), 50):
        asyncio.create_task(bybit_worker(bybit_syms[idx:idx + 50], idx // 50 + 1))
    for idx in range(0, len(binance_syms), 40):
        asyncio.create_task(binance_worker(binance_syms[idx:idx + 40], idx // 40 + 1))
    asyncio.create_task(binance_24h_refresher())
    asyncio.create_task(analyzer_loop())

@app.get("/", response_class=HTMLResponse)
async def index():
    with open("index.html", "r", encoding="utf-8") as f:
        return f.read()

@app.get("/api/screener")
async def get_screener():
    items = [v for v in market_state.values() if v.get("price", 0) > 0 and "wall_usd" in v]
    return JSONResponse({"count": len(items), "items": items})

@app.get("/api/klines")
async def get_klines(symbol: str = Query("BTCUSDT:BY"), interval: str = Query("5"), limit: int = Query(300)):
    is_bn = symbol.endswith(":BN")
    raw_sym = symbol.replace(":BN", "").replace(":BY", "")
    async with httpx.AsyncClient(timeout=5.0) as client:
        if is_bn:
            bn_int = {"1": "1m", "5": "5m", "15": "15m", "60": "1h"}.get(interval, "5m")
            resp = await client.get(f"{BINANCE_REST}/fapi/v1/klines", params={"symbol": raw_sym, "interval": bn_int, "limit": limit})
            raw = resp.json()
            candles = [
                {"time": int(r[0]) // 1000, "open": float(r[1]), "high": float(r[2]), "low": float(r[3]), "close": float(r[4]), "volume": float(r[5])}
                for r in raw
            ]
        else:
            resp = await client.get(f"{BYBIT_REST}/v5/market/kline", params={"category": "linear", "symbol": raw_sym, "interval": interval, "limit": limit})
            raw = resp.json().get("result", {}).get("list", [])
            candles = [
                {"time": int(r[0]) // 1000, "open": float(r[1]), "high": float(r[2]), "low": float(r[3]), "close": float(r[4]), "volume": float(r[5])}
                for r in reversed(raw)
            ]
        return JSONResponse({"symbol": symbol, "candles": candles})

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8005)
