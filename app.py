import gc
import os
import threading
import time
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from flask import Flask, jsonify
import pandas as pd
import requests
import yfinance as yf

# ================= સેટિંગ્સ =================
BOT_TOKEN = os.environ.get("TELEGRAM_TOKEN", "")
CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "")

CRYPTO_SYMBOLS = ["BTCUSDT"]
COMMODITY_SYMBOLS = {
    "GC=F": "GOLD (COMEX)",
    "CL=F": "CRUDE OIL (WTI)",
}
NSE_STOCKS_FILE = "nse_stocks.txt"
DEFAULT_NSE = [
    "^NSEI", "^NSEBANK", "RELIANCE.NS", "HDFCBANK.NS", "ICICIBANK.NS",
    "SBIN.NS", "INFY.NS", "TCS.NS", "LT.NS", "AXISBANK.NS",
]

FVG_TFS = ["1h", "4h", "1d", "1w"]   # ફક્ત 1H, 4H, D, W FVG
CHECK_EVERY_SECONDS = 25             # દર 25 સેકન્ડે 1m લાઇવ કેન્ડલ ચેક
REFRESH_FVG_MINUTES = 15             # દર 15 મિનિટે નવા HTF FVG અપડેટ
BATCH_SIZE = 20                      # Render 512MB RAM માટે સેફ બેચ સાઇઝ

IST = ZoneInfo("Asia/Kolkata")
BINANCE_URL = "https://data-api.binance.vision/api/v3/klines"

app = Flask(__name__)

STATUS = {
    "started_at": datetime.now(IST).strftime("%d-%b %I:%M:%S %p IST"),
    "last_scan": "Starting...",
    "symbols_monitored": 0,
    "untested_boxes": 0,
    "alerts_sent": 0,
}


# ================= હેલ્પર્સ =================
def is_nse_open():
    now = datetime.now(IST)
    if now.weekday() >= 5:
        return False
    mins = now.hour * 60 + now.minute
    return (9 * 60 + 15) <= mins <= (15 * 60 + 30)


def is_commodity_open():
    now = datetime.now(IST)
    if now.weekday() == 5 and now.hour >= 4:
        return False
    if now.weekday() == 6:
        return False
    return True


def load_nse_symbols():
    if not os.path.exists(NSE_STOCKS_FILE):
        return DEFAULT_NSE
    symbols = []
    with open(NSE_STOCKS_FILE, "r") as f:
        for line in f:
            s = line.strip().upper()
            if not s or s.startswith("#") or s == "TATAMOTORS":
                continue
            if not s.startswith("^") and not s.endswith(".NS"):
                s = f"{s}.NS"
            symbols.append(s)
    return symbols[:50] if symbols else DEFAULT_NSE  # ફાસ્ટ 1m સ્કેન અને 512MB RAM માટે 50 સુધી


def send_telegram(msg):
    if not BOT_TOKEN or not CHAT_ID:
        print("Telegram Token/Chat ID સેટ નથી:", msg)
        return False
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    try:
        r = requests.post(
            url,
            json={"chat_id": CHAT_ID, "text": msg, "parse_mode": "HTML"},
            timeout=15,
        )
        r.raise_for_status()
        return True
    except Exception as e:
        print(f"Telegram Error: {e}")
        return False


# ================= FVG લોજિક (pmk07 મુજબ) =================
def find_fvgs(symbol, candles, tf):
    boxes = []
    for i in range(2, len(candles)):
        c0 = candles[i - 2]
        c2 = candles[i]
        if c2["low"] > c0["high"]:
            boxes.append({
                "id": f"{symbol}_{tf}_BULL_{c2['close_time']}",
                "tf": tf, "type": "BULL",
                "top": c2["low"], "bottom": c0["high"],
                "formed_at": c2["close_time"],
                "tested": False, "alive": True, "idx": i,
            })
        elif c0["low"] > c2["high"]:
            boxes.append({
                "id": f"{symbol}_{tf}_BEAR_{c2['close_time']}",
                "tf": tf, "type": "BEAR",
                "top": c0["low"], "bottom": c2["high"],
                "formed_at": c2["close_time"],
                "tested": False, "alive": True, "idx": i,
            })
    return boxes


def update_box(box, candle):
    if not box["alive"]:
        return None
    if box["type"] == "BULL":
        if candle["low"] < box["bottom"]:
            box["alive"] = False
            return "BROKEN"
        elif candle["low"] < box["top"]:
            was_untested = not box["tested"]
            box["top"] = candle["low"]
            box["tested"] = True
            return "COLOR_CHANGED" if was_untested else "RETEST"
    else:
        if candle["high"] > box["top"]:
            box["alive"] = False
            return "BROKEN"
        elif candle["high"] > box["bottom"]:
            was_untested = not box["tested"]
            box["bottom"] = candle["high"]
            box["tested"] = True
            return "COLOR_CHANGED" if was_untested else "RETEST"
    return None


def get_untested_boxes(symbol, tf_candles_map, history_15m, history_1m, alerted_ids):
    untested = []
    first_15m = history_15m[0]["open_time"] if history_15m else float("inf")
    first_1m = history_1m[0]["open_time"] if history_1m else float("inf")

    for tf, tf_candles in tf_candles_map.items():
        if len(tf_candles) < 3:
            continue
        for box in find_fvgs(symbol, tf_candles, tf):
            if box["id"] in alerted_ids:
                continue
            for c in tf_candles[box["idx"] + 1:]:
                if c["open_time"] < first_15m:
                    update_box(box, c)
                    if not box["alive"] or box["tested"]:
                        break
            if not box["alive"] or box["tested"]:
                continue
            for c15 in history_15m:
                if box["formed_at"] < c15["open_time"] < first_1m:
                    update_box(box, c15)
                    if not box["alive"] or box["tested"]:
                        break
            if not box["alive"] or box["tested"]:
                continue
            for c1 in history_1m:
                if c1["open_time"] > box["formed_at"]:
                    update_box(box, c1)
                    if not box["alive"] or box["tested"]:
                        break
            if box["alive"] and not box["tested"]:
                untested.append(box)
    return untested


# ================= ડેટા ફેચિંગ =================
def fetch_binance(symbol, interval, limit=200, include_live=False):
    r = requests.get(
        BINANCE_URL,
        params={"symbol": symbol, "interval": interval, "limit": limit},
        timeout=10,
    )
    r.raise_for_status()
    now_ms = int(time.time() * 1000)
    out = []
    for k in r.json():
        if include_live or int(k[6]) < now_ms:
            out.append({
                "open_time": int(k[0]),
                "open": float(k[1]), "high": float(k[2]),
                "low": float(k[3]), "close": float(k[4]),
                "close_time": int(k[6]),
            })
    return out


def extract_df(data, ticker, is_single):
    if data is None or data.empty:
        return pd.DataFrame()
    if isinstance(data.columns, pd.MultiIndex):
        if ticker in data.columns.get_level_values(0):
            df = data[ticker].copy()
        elif ticker in data.columns.get_level_values(1):
            df = data.xs(ticker, axis=1, level=1).copy()
        else:
            return pd.DataFrame()
    else:
        df = data.copy() if is_single else pd.DataFrame()
    return df.dropna(subset=["Open", "High", "Low", "Close"])


def resample_4h(df_1h, is_nse=False):
    if df_1h is None or df_1h.empty:
        return pd.DataFrame()
    df = df_1h.copy()
    if df.index.tz is None:
        df.index = df.index.tz_localize("UTC")
    if is_nse:
        df.index = df.index.tz_convert(IST)
        res = df.resample("4h", origin="start_day", offset="1h15min").agg(
            {"Open": "first", "High": "max", "Low": "min", "Close": "last"}
        )
    else:
        df.index = df.index.tz_convert("UTC")
        res = df.resample("4h").agg(
            {"Open": "first", "High": "max", "Low": "min", "Close": "last"}
        )
    return res.dropna(subset=["Open", "High", "Low", "Close"])


def df_to_candles(df, tf_minutes, is_dw=False, tz_name="UTC", include_live=False):
    if df is None or df.empty:
        return []
    now_ms = int(time.time() * 1000)
    idx = df.index
    if idx.tz is None:
        idx = idx.tz_localize(tz_name)
    idx_utc = idx.tz_convert("UTC")
    today_local = datetime.now(ZoneInfo(tz_name)).date()
    curr_week_start = today_local - timedelta(days=today_local.weekday())

    candles = []
    for i in range(len(df)):
        open_ms = int(idx_utc[i].timestamp() * 1000)
        close_ms = open_ms + tf_minutes * 60 * 1000 - 1
        if not include_live:
            if is_dw:
                bar_date = idx[i].date()
                if tf_minutes == 1440 and bar_date >= today_local:
                    continue
                if tf_minutes == 10080 and bar_date >= curr_week_start:
                    continue
            elif close_ms >= now_ms:
                continue
        candles.append({
            "open_time": open_ms,
            "open": float(df["Open"].iloc[i]),
            "high": float(df["High"].iloc[i]),
            "low": float(df["Low"].iloc[i]),
            "close": float(df["Close"].iloc[i]),
            "close_time": close_ms,
        })
    return candles


def build_all_boxes(alerted_ids):
    cache = {}

    # 1. Crypto (24x7)
    for sym in CRYPTO_SYMBOLS:
        try:
            tf_map = {tf: fetch_binance(sym, tf, limit=200, include_live=False) for tf in FVG_TFS}
            h15 = fetch_binance(sym, "15m", limit=400, include_live=False)
            h1 = fetch_binance(sym, "1m", limit=200, include_live=False)
            cache[sym] = {
                "type": "crypto", "label": sym,
                "boxes": get_untested_boxes(sym, tf_map, h15, h1, alerted_ids),
            }
        except Exception as e:
            print(f"Crypto build error {sym}: {e}")

    # 2. Commodity & NSE (ફક્ત માર્કેટ ચાલુ હોય ત્યારે)
    yf_groups = []
    if is_commodity_open():
        yf_groups.append((list(COMMODITY_SYMBOLS.keys()), COMMODITY_SYMBOLS, False))
    if is_nse_open():
        yf_groups.append((load_nse_symbols(), {"^NSEI": "NIFTY 50", "^NSEBANK": "BANK NIFTY"}, True))

    for tickers, name_map, is_nse in yf_groups:
        tz_name = "Asia/Kolkata" if is_nse else "America/New_York"
        for i in range(0, len(tickers), BATCH_SIZE):
            batch = tickers[i:i + BATCH_SIZE]
            is_single = len(batch) == 1
            try:
                d1m = yf.download(batch, period="1d", interval="1m", group_by="ticker", progress=False, auto_adjust=False)
                d15 = yf.download(batch, period="15d", interval="15m", group_by="ticker", progress=False, auto_adjust=False)
                d1h = yf.download(batch, period="60d", interval="1h", group_by="ticker", progress=False, auto_adjust=False)
                d1d = yf.download(batch, period="1y", interval="1d", group_by="ticker", progress=False, auto_adjust=False)
                d1w = yf.download(batch, period="3y", interval="1wk", group_by="ticker", progress=False, auto_adjust=False)

                for t in batch:
                    try:
                        df1h = extract_df(d1h, t, is_single)
                        tf_map = {
                            "1h": df_to_candles(df1h, 60, False, tz_name),
                            "4h": df_to_candles(resample_4h(df1h, is_nse), 240, False, tz_name),
                            "1d": df_to_candles(extract_df(d1d, t, is_single), 1440, True, tz_name),
                            "1w": df_to_candles(extract_df(d1w, t, is_single), 10080, True, tz_name),
                        }
                        h15 = df_to_candles(extract_df(d15, t, is_single), 15, False, tz_name)
                        h1 = df_to_candles(extract_df(d1m, t, is_single), 1, False, tz_name)
                        cache[t] = {
                            "type": "nse" if is_nse else "commodity",
                            "label": name_map.get(t, t.replace(".NS", "")),
                            "boxes": get_untested_boxes(t, tf_map, h15, h1, alerted_ids),
                        }
                    except Exception as e:
                        print(f"Ticker error {t}: {e}")
            except Exception as e:
                print(f"YF batch error: {e}")

    gc.collect()
    STATUS["symbols_monitored"] = len(cache)
    STATUS["untested_boxes"] = sum(len(v["boxes"]) for v in cache.values())
    return cache


def check_live_touches(cache, alerted_ids):
    now_str = datetime.now(IST).strftime("%I:%M:%S %p IST")

    def process(sym, live_candles):
        info = cache.get(sym)
        if not info or not live_candles:
            return
        hits = []
        ltp = live_candles[-1]["close"]
        for c in live_candles:
            for box in info["boxes"]:
                if not box["alive"] or box["tested"] or box["id"] in alerted_ids:
                    continue
                if c["open_time"] <= box["formed_at"]:
                    continue
                orig_b, orig_t = box["bottom"], box["top"]
                if update_box(box, c) == "COLOR_CHANGED":
                    alerted_ids.add(box["id"])
                    if len(alerted_ids) > 2000:
                        alerted_ids.pop()
                    icon = "🟢 Bullish FVG" if box["type"] == "BULL" else "🔴 Bearish FVG"
                    hits.append(
                        f"• <b>{box['tf'].upper()} {icon}</b> → Gray (Tested)\n"
                        f"  Zone: {orig_b:,.2f} - {orig_t:,.2f}"
                    )
        if hits:
            msg = (
                f"⚡ <b>LIVE 1m FVG TOUCH — {info['label']}</b>\n"
                f"🕒 {now_str} | LTP: <b>{ltp:,.2f}</b>\n\n"
                + "\n".join(hits)
            )
            if send_telegram(msg):
                STATUS["alerts_sent"] += 1

    # 1. Crypto Live 1m
    for sym in CRYPTO_SYMBOLS:
        try:
            process(sym, fetch_binance(sym, "1m", limit=2, include_live=True))
        except Exception as e:
            print(f"Live crypto error {sym}: {e}")

    # 2. YF Live 1m (ફક્ત ખુલ્લા માર્કેટ માટે)
    yf_tickers = [
        t for t, v in cache.items()
        if v["boxes"] and (
            (v["type"] == "nse" and is_nse_open()) or
            (v["type"] == "commodity" and is_commodity_open())
        )
    ]
    for i in range(0, len(yf_tickers), BATCH_SIZE):
        batch = yf_tickers[i:i + BATCH_SIZE]
        is_single = len(batch) == 1
        try:
            d1m = yf.download(batch, period="1d", interval="1m", group_by="ticker", progress=False, auto_adjust=False)
            for t in batch:
                tz_name = "Asia/Kolkata" if cache[t]["type"] == "nse" else "America/New_York"
                candles = df_to_candles(extract_df(d1m, t, is_single), 1, False, tz_name, include_live=True)
                if candles:
                    process(t, candles[-2:])
        except Exception as e:
            print(f"Live YF error: {e}")

    STATUS["last_scan"] = now_str


def scanner_loop():
    alerted_ids = set()
    cache = {}
    last_refresh = 0
    prev_nse_open = False
    send_telegram("⚡ <b>Render Live 1m FVG Bot ચાલુ થઈ ગયું!</b>\nMonitoring: 1H, 4H, D, W FVG")

    while True:
        try:
            now = time.time()
            nse_now = is_nse_open()
            if (now - last_refresh >= REFRESH_FVG_MINUTES * 60) or (nse_now and not prev_nse_open):
                cache = build_all_boxes(alerted_ids)
                last_refresh = now
            prev_nse_open = nse_now
            check_live_touches(cache, alerted_ids)
        except Exception as e:
            print(f"Loop error: {e}")
        time.sleep(CHECK_EVERY_SECONDS)


# ================= Flask વેબ રૂટ્સ =================
@app.route("/")
def home():
    return jsonify({"status": "running", **STATUS}), 200


@app.route("/test")
def test_alert():
    ok = send_telegram(
        f"✅ <b>Render Telegram ટેસ્ટ સફળ!</b>\n"
        f"Symbols: {STATUS['symbols_monitored']} | Untested FVG: {STATUS['untested_boxes']}\n"
        f"Last Scan: {STATUS['last_scan']}"
    )
    return jsonify({"telegram_sent": ok, **STATUS}), 200


_started = False
if not _started:
    _started = True
    threading.Thread(target=scanner_loop, daemon=True).start()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 10000)))
