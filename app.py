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
BINANCE_REST = "https://data-api." + "binance.vision"
BINANCE_STREAM = "wss://data-stream." + "binance.vision"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
}

market_state: Dict[str, Dict[str, Any]] = {}
orderbooks: Dict[str, Dict[str, Dict[float, float]]] = {}
wall_timers: Dict[str, Dict[str, Dict[str, float]]] = {}
kline_history: Dict[str, deque] = {}
bn_discovered_syms: Dict[str, float] = {}

BAD_PREFIXES = (
    "XAG", "XAU", "CL", "BZ", "NG", "SOXL", "SOXS", "QQQ", "SPY", "IWM", "TLT", "GLD", "SLV",
    "HOOD", "MARA", "RIOT", "XYZ", "AMD", "AAPL", "AMZN", "ARM", "ASML", "AVGO", "BABA",
    "ADBE", "AMAT", "NVDA", "TSLA", "META", "MSFT", "GOOGL", "NFLX", "COIN", "MSTR",
    "PLTR", "INTC", "QCOM", "MU", "ORCL", "CRM", "UBER", "DIS", "PYPL", "SQ", "SHOP",
    "SNOW", "BA", "CAT", "GE", "JPM", "V", "MA", "WMT", "KO", "PEP", "MCD", "NKE",
    "XOM", "CVX", "PFE", "JNJ", "UNH", "LLY", "USDC", "FDUSD", "USDE", "TUSD", "BUSD",
    "EUR", "RLUSD", "USD1", "USDP", "DAI", "PAXG", "XAUT", "AEUR", "EURI"
)

CORE_BN_SYMBOLS = [
    "BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "DOGEUSDT", "BNBUSDT", "ADAUSDT", "AVAXUSDT",
    "LINKUSDT", "SUIUSDT", "TRXUSDT", "DOTUSDT", "NEARUSDT", "LTCUSDT", "APTUSDT", "UNIUSDT",
    "PEPEUSDT", "BCHUSDT", "ATOMUSDT", "ETCUSDT", "FILUSDT", "INJUSDT", "OPUSDT", "ARBUSDT",
    "AAVEUSDT", "RENDERUSDT", "TIAUSDT", "FETUSDT", "SEIUSDT", "WLDUSDT", "ALGOUSDT", "VETUSDT",
    "HBARUSDT", "ICPUSDT", "STXUSDT", "IMXUSDT", "GRTUSDT", "TAOUSDT", "ONDOUSDT", "JUPUSDT",
    "PYTHUSDT", "WIFUSDT", "BONKUSDT", "FLOKIUSDT", "ORDIUSDT", "GALAUSDT", "SANDUSDT", "MANAUSDT",
    "AXSUSDT", "EGLDUSDT", "THETAUSDT", "RUNEUSDT", "FLOWUSDT", "CHZUSDT", "CRVUSDT", "LDOUSDT",
    "SNXUSDT", "COMPUSDT", "DYDXUSDT", "PENDLEUSDT", "ENAUSDT", "EIGENUSDT", "SHIBUSDT", "LUNCUSDT",
    "WUSDT", "STRKUSDT", "ZROUSDT", "ZKUSDT", "NOTUSDT", "DOGSUSDT", "TONUSDT", "NEIROUSDT",
    "PNUTUSDT", "ACTUSDT", "PENGUUSDT", "TRUMPUSDT", "BERAUSDT", "KAITOUSDT", "POLUSDT", "KASUSDT",
    "BOMEUSDT", "ETHFIUSDT", "REZUSDT", "BBUSDT", "IOUSDT", "LISTAUSDT", "SCRUSDT", "HMSTRUSDT",
    "CATIUSDT", "KAIAUSDT", "COWUSDT", "CETUSUSDT", "USUALUSDT", "MOVEUSDT", "MEUSDT", "VANAUSDT"
]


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
    if len(book["b"]) > 120:
        for p in sorted(book["b"].keys())[:-90]:
            book["b"].pop(p, None)
    if len(book["a"]) > 120:
        for p in sorted(book["a"].keys())[90:]:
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
    avg = sum(x["turnover"] for x in cs) / len(cs)
    vi1 = round(v1 / avg, 2) if avg > 0 else 0.0
    vi5 = round((v5 / min(5, len(cs))) / avg, 2) if avg > 0 else 0.0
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
def analyze_symbol(key: str):
    st = market_state.get(key)
    book = orderbooks.get(key)
    if not st or not book or st.get("price", 0) <= 0:
        return
    price = st["price"]
    now = time.time()
    bids_all = sorted(
        [{"price": p, "usd": p * q} for p, q in book["b"].items() if price * 0.90 <= p < price],
        key=lambda x: x["usd"],
        reverse=True,
    )
    asks_all = sorted(
        [{"price": p, "usd": p * q} for p, q in book["a"].items() if price < p <= price * 1.10],
        key=lambda x: x["usd"],
        reverse=True,
    )
    bids_top, asks_top = bids_all[:20], asks_all[:20]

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
    st["wall_side"], st["wall_price"], st["wall_usd"], st["wall_dist"], st["wall_life"] = (
        side,
        wp,
        round(wu),
        round(dist, 2),
        life,
    )
    st["bid_pressure"] = round(tb / (tb + ta) * 100, 1) if (tb + ta) > 0 else 50.0
    st["bids_top"] = [
        {
            "price": x["price"],
            "usd": round(x["usd"]),
            "dist": round((price - x["price"]) / price * 100, 2),
            "life": int(now - sym_timers[f"BID_{x['price']}"]["since"]) if f"BID_{x['price']}" in sym_timers else 0,
        }
        for x in bids_top[:12]
    ]
    st["asks_top"] = [
        {
            "price": x["price"],
            "usd": round(x["usd"]),
            "dist": round((x["price"] - price) / price * 100, 2),
            "life": int(now - sym_timers[f"ASK_{x['price']}"]["since"]) if f"ASK_{x['price']}" in sym_timers else 0,
        }
        for x in asks_top[:12]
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
                    elif topic.startswith("orderbook.50."):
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


async def binance_ticker_stream():
    url = f"{BINANCE_STREAM}/stream?streams=!ticker@arr"
    while True:
        try:
            async with websockets.connect(
                url, ping_interval=20, ping_timeout=None, max_size=None, additional_headers=HEADERS
            ) as ws:
                print("[Binance Tickers] Online")
                async for raw in ws:
                    msg = json.loads(raw)
                    d = msg.get("data", [])
                    if isinstance(d, list):
                        for item in d:
                            sym = item.get("s", "")
                            if not is_valid_coin(sym):
                                continue
                            vol = float(item.get("q", 0))
                            if vol < 1_000_000:
                                continue
                            bn_discovered_syms[sym] = vol
                            key = f"{sym}:BN"
                            st = market_state.setdefault(
                                key,
                                {
                                    "symbol": key,
                                    "exchange": "BINANCE",
                                    "raw_symbol": sym,
                                    "price": 0.0,
                                    "pct24h": 0.0,
                                    "turnover24h": 0.0,
                                    "funding": 0.0,
                                },
                            )
                            st["price"] = float(item.get("c", 0))
                            if "P" in item:
                                st["pct24h"] = round(float(item["P"]), 2)
                            st["turnover24h"] = vol
        except Exception as e:
            print(f"[Binance Tickers] Reconnecting: {e}")
            await asyncio.sleep(3)
async def start_binance_workers():
    asyncio.create_task(binance_ticker_stream())
    top_bn = []
    try:
        async with httpx.AsyncClient(timeout=10.0, headers=HEADERS) as c:
            r = await c.get(f"{BINANCE_REST}/api/v3/ticker/24hr")
            data = r.json()
            if isinstance(data, list) and len(data) > 0:
                coins = [
                    x for x in data
                    if isinstance(x, dict)
                    and is_valid_coin(x.get("symbol", ""))
                    and float(x.get("quoteVolume", 0)) >= 1_500_000
                ]
                coins.sort(key=lambda x: float(x.get("quoteVolume", 0)), reverse=True)
                for x in coins[:150]:
                    sym = x["symbol"]
                    top_bn.append(sym)
                    key = f"{sym}:BN"
                    market_state[key] = {
                        "symbol": key,
                        "exchange": "BINANCE",
                        "raw_symbol": sym,
                        "price": float(x.get("lastPrice", 0)),
                        "pct24h": round(float(x.get("priceChangePercent", 0)), 2),
                        "turnover24h": float(x.get("quoteVolume", 0)),
                        "funding": 0.0,
                    }
    except Exception as e:
        print("Binance vision ticker fetch fallback:", e)

    if not top_bn:
        top_bn = [s for s in CORE_BN_SYMBOLS if is_valid_coin(s)][:100]
        for sym in top_bn:
            key = f"{sym}:BN"
            market_state.setdefault(
                key,
                {
                    "symbol": key,
                    "exchange": "BINANCE",
                    "raw_symbol": sym,
                    "price": 0.0,
                    "pct24h": 0.0,
                    "turnover24h": 5_000_000.0,
                    "funding": 0.0,
                },
            )

    print(f"[Binance] Starting {(len(top_bn) + 49) // 50} clean workers for {len(top_bn)} coins")
    for idx in range(0, len(top_bn), 50):
        asyncio.create_task(binance_depth_worker(top_bn[idx:idx + 50], idx // 50 + 1))
        await asyncio.sleep(1.0)


async def binance_depth_worker(chunks: List[str], wid: int):
    url = f"{BINANCE_STREAM}/stream"
    streams = []
    for s in chunks:
        sl = s.lower()
        streams.append(f"{sl}@depth20@500ms")
        streams.append(f"{sl}@kline_1m")
    while True:
        try:
            async with websockets.connect(
                url, ping_interval=20, ping_timeout=None, max_size=None, additional_headers=HEADERS
            ) as ws:
                for i in range(0, len(streams), 30):
                    await ws.send(
                        json.dumps(
                            {
                                "method": "SUBSCRIBE",
                                "params": streams[i:i + 30],
                                "id": wid * 100 + i,
                            }
                        )
                    )
                    await asyncio.sleep(0.55)
                print(f"[Binance Depth {wid}] Online ({len(chunks)} coins)")
                async for raw in ws:
                    packet = json.loads(raw)
                    if not isinstance(packet, dict):
                        continue
                    stream_name = packet.get("stream", "")
                    msg = packet.get("data", packet)
                    if not isinstance(msg, dict):
                        continue

                    if "@depth20" in stream_name:
                        sym = stream_name.split("@")[0].upper()
                        key = f"{sym}:BN"
                        update_local_book(key, "snapshot", msg.get("bids", []), msg.get("asks", []))
                    elif msg.get("e") == "kline":
                        sym = msg.get("s", "").upper()
                        k = msg.get("k", {})
                        if sym and k:
                            key = f"{sym}:BN"
                            c_price = float(k["c"])
                            st = market_state.setdefault(
                                key,
                                {
                                    "symbol": key,
                                    "exchange": "BINANCE",
                                    "raw_symbol": sym,
                                    "price": c_price,
                                    "pct24h": 0.0,
                                    "turnover24h": 5_000_000.0,
                                    "funding": 0.0,
                                },
                            )
                            st["price"] = c_price
                            update_1m_candle(
                                key, int(k["t"]), float(k["h"]), float(k["l"]), c_price, float(k["q"])
                            )
        except Exception as e:
            print(f"[Binance Depth {wid}] Reconnecting: {e}")
            await asyncio.sleep(4)


async def analyzer_loop():
    while True:
        keys = list(market_state.keys())
        for i in range(0, len(keys), 60):
            for key in keys[i:i + 60]:
                analyze_symbol(key)
            await asyncio.sleep(0.15)
        await asyncio.sleep(0.8)


@app.on_event("startup")
async def startup_event():
    bybit_syms = await get_bybit_top_symbols()
    print(f"Loaded: Bybit={len(bybit_syms)}")
    for idx in range(0, len(bybit_syms), 45):
        asyncio.create_task(bybit_worker(bybit_syms[idx:idx + 45], idx // 45 + 1))
    asyncio.create_task(start_binance_workers())
    asyncio.create_task(analyzer_loop())


@app.get("/", response_class=HTMLResponse)
async def index():
    with open("index.html", "r", encoding="utf-8") as f:
        return f.read()


@app.get("/api/screener")
async def get_screener():
    items = [
        v for v in market_state.values()
        if v.get("price", 0) > 0 and "wall_usd" in v and v.get("turnover24h", 0) >= 500_000
    ]
    return JSONResponse({"count": len(items), "items": items})


@app.get("/api/klines")
async def get_klines(symbol: str = Query("BTCUSDT:BY"), interval: str = Query("5"), limit: int = Query(300)):
    is_bn = symbol.endswith(":BN")
    raw_sym = symbol.replace(":BN", "").replace(":BY", "")
    async with httpx.AsyncClient(timeout=5.0, headers=HEADERS) as client:
        if is_bn:
            try:
                bn_int = {"1": "1m", "5": "5m", "15": "15m", "60": "1h"}.get(interval, "5m")
                resp = await client.get(
                    f"{BINANCE_REST}/api/v3/klines",
                    params={"symbol": raw_sym, "interval": bn_int, "limit": limit},
                )
                raw = resp.json()
                if isinstance(raw, list) and len(raw) > 0:
                    candles = [
                        {
                            "time": int(r[0]) // 1000,
                            "open": float(r[1]),
                            "high": float(r[2]),
                            "low": float(r[3]),
                            "close": float(r[4]),
                            "volume": float(r[5]),
                        }
                        for r in raw
                    ]
                    return JSONResponse({"symbol": symbol, "candles": candles})
            except Exception:
                pass
        by_sym = raw_sym + "1000USDT" if (is_bn and f"{raw_sym}1000USDT:BY" in market_state) else raw_sym
        if is_bn and raw_sym in ("PEPEUSDT", "SHIBUSDT", "BONKUSDT", "FLOKIUSDT", "LUNCUSDT", "XECUSDT"):
            by_sym = "1000" + raw_sym
        resp = await client.get(
            f"{BYBIT_REST}/v5/market/kline",
            params={"category": "linear", "symbol": by_sym, "interval": interval, "limit": limit},
        )
        raw = resp.json().get("result", {}).get("list", [])
        candles = [
            {
                "time": int(r[0]) // 1000,
                "open": float(r[1]),
                "high": float(r[2]),
                "low": float(r[3]),
                "close": float(r[4]),
                "volume": float(r[5]),
            }
            for r in reversed(raw)
        ]
        return JSONResponse({"symbol": symbol, "candles": candles})


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8005)
