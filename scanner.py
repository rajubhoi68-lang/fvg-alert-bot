import json
import os
import time
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
import pandas as pd
import requests
import yfinance as yf

# ================= સેટિંગ્સ =================
CRYPTO_SYMBOLS = ["BTCUSDT"]
COMMODITY_SYMBOLS = {
    "GC=F": "GOLD (COMEX)",
    "CL=F": "CRUDE OIL (WTI)",
}
NSE_STOCKS_FILE = "nse_stocks.txt"

# કયા ટાઇમફ્રેમના FVG ચેક કરવા
CRYPTO_FVG_TFS = ["15m", "1h", "4h", "1d", "1w"]
COMMODITY_FVG_TFS = ["15m", "1h", "4h", "1d", "1w"]
NSE_FVG_TFS = ["4h", "1d", "1w"]   # 15m/1h પણ જોઈએ તો ["15m", "1h", "4h", "1d", "1w"] કરો

CHANGE_LVL = True        # Price touch સાથે બોક્સ લેવલ બદલવું (pmk07 મુજબ)
ALERT_ON_RETEST = False  # True કરો જો Gray (Tested) FVG પર ફરી ટચનું એલર્ટ જોઈએ

BOT_TOKEN = os.environ.get("TELEGRAM_TOKEN", "")
CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "")
FORCE_RUN = os.environ.get("FORCE_RUN", "false").lower() == "true"
STATE_FILE = "state.json"

IST = ZoneInfo("Asia/Kolkata")
BINANCE_URL = "https://data-api.binance.vision/api/v3/klines"
BATCH_SIZE = 40


# ================= ટાઇમ અને સ્ટેટ હેલ્પર્સ =================
def is_nse_open():
    if FORCE_RUN:
        return True
    now = datetime.now(IST)
    if now.weekday() >= 5:  # શનિ-રવિ બંધ
        return False
    mins = now.hour * 60 + now.minute
    return (9 * 60 + 20) <= mins <= (15 * 60 + 45)


def is_commodity_open():
    if FORCE_RUN:
        return True
    now = datetime.now(IST)
    # શનિવાર સવારે 4:00 AM થી રવિવાર રાત સુધી કોમોડિટી માર્કેટ બંધ
    if now.weekday() == 5 and now.hour >= 4:
        return False
    if now.weekday() == 6:
        return False
    return True


def load_state():
    if os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE, "r") as f:
                return json.load(f)
        except Exception:
            return {}
    return {}


def save_state(state):
    with open(STATE_FILE, "w") as f:
        json.dump(state, f, indent=2)


def load_nse_symbols():
    if not os.path.exists(NSE_STOCKS_FILE):
        return []
    symbols = []
    with open(NSE_STOCKS_FILE, "r") as f:
        for line in f:
            s = line.strip().upper()
            if not s or s.startswith("#"):
                continue
            if not s.startswith("^") and not s.endswith(".NS"):
                s = f"{s}.NS"
            symbols.append(s)
    return symbols


def send_telegram(message):
    if not BOT_TOKEN or not CHAT_ID:
        print("Telegram Token/Chat ID નથી:\n", message)
        return
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    # 4096 અક્ષરની લિમિટ માટે મેસેજને ટુકડામાં વહેંચો
    chunks = []
    while len(message) > 3500:
        split_at = message.rfind("\n", 0, 3500)
        if split_at == -1:
            split_at = 3500
        chunks.append(message[:split_at])
        message = message[split_at:].lstrip()
    if message:
        chunks.append(message)

    for chunk in chunks:
        r = requests.post(
            url,
            json={"chat_id": CHAT_ID, "text": chunk, "parse_mode": "HTML"},
            timeout=20,
        )
        r.raise_for_status()
        time.sleep(0.4)


# ================= FVG કોર લોજિક (pmk07) =================
def find_fvgs(candles, tf):
    boxes = []
    for i in range(2, len(candles)):
        c0 = candles[i - 2]
        c2 = candles[i]
        if c2["low"] > c0["high"]:
            boxes.append({
                "tf": tf, "type": "BULL",
                "top": c2["low"], "bottom": c0["high"],
                "formed_at": c2["close_time"],
                "tested": False, "alive": True, "idx": i,
            })
        elif c0["low"] > c2["high"]:
            boxes.append({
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
            event = "RETEST" if box["tested"] else "FRESH_TOUCH"
            if CHANGE_LVL:
                box["top"] = candle["low"]
            box["tested"] = True
            return event
    else:
        if candle["high"] > box["top"]:
            box["alive"] = False
            return "BROKEN"
        elif candle["high"] > box["bottom"]:
            event = "RETEST" if box["tested"] else "FRESH_TOUCH"
            if CHANGE_LVL:
                box["bottom"] = candle["high"]
            box["tested"] = True
            return event
    return None


def evaluate_symbol(symbol_key, display_name, candles_15m, tf_candles_map, state):
    if len(candles_15m) < 5:
        return []

    latest_close_ts = candles_15m[-1]["close_time"]
    last_ts = state.get(symbol_key, 0)

    if last_ts == 0 or FORCE_RUN:
        target_candles = [candles_15m[-1]]
    else:
        target_candles = [c for c in candles_15m if c["close_time"] > last_ts]

    if not target_candles:
        return []

    first_15m_open = candles_15m[0]["open_time"]
    first_target_open = target_candles[0]["open_time"]
    history_15m = [c for c in candles_15m if c["open_time"] < first_target_open]

    all_boxes = []
    for tf, tf_candles in tf_candles_map.items():
        if len(tf_candles) < 3:
            continue
        boxes = find_fvgs(tf_candles, tf)
        for box in boxes:
            for c in tf_candles[box["idx"] + 1:]:
                if c["open_time"] < first_15m_open:
                    update_box(box, c)
                    if not box["alive"]:
                        break
            if not box["alive"]:
                continue
            for c15 in history_15m:
                if c15["open_time"] > box["formed_at"]:
                    update_box(box, c15)
                    if not box["alive"]:
                        break
            if box["alive"]:
                all_boxes.append(box)

    alerts = []
    for c15 in target_candles:
        hits = []
        for box in all_boxes:
            if not box["alive"] or c15["open_time"] <= box["formed_at"]:
                continue
            orig_top, orig_bottom = box["top"], box["bottom"]
            event = update_box(box, c15)
            if event == "FRESH_TOUCH" or (ALERT_ON_RETEST and event == "RETEST"):
                icon = "🟢 Bull" if box["type"] == "BULL" else "🔴 Bear"
                hits.append(f"{box['tf'].upper()} {icon} ({orig_bottom:,.2f} - {orig_top:,.2f})")

        if hits:
            ctime = datetime.fromtimestamp(c15["open_time"] / 1000, IST).strftime("%d-%b %I:%M %p")
            alerts.append(
                f"<b>{display_name}</b> | Close: {c15['close']:,.2f} ({ctime})\n"
                + "\n".join(f"  • {h}" for h in hits)
            )

    state[symbol_key] = latest_close_ts
    return alerts


# ================= ડેટા ફેચિંગ (Binance & yfinance) =================
def fetch_binance_klines(symbol, interval, limit=250):
    resp = requests.get(
        BINANCE_URL,
        params={"symbol": symbol, "interval": interval, "limit": limit},
        timeout=15,
    )
    resp.raise_for_status()
    now_ms = int(time.time() * 1000)
    out = []
    for k in resp.json():
        if int(k[6]) < now_ms:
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
        # NSE 4H: 09:15-13:15 અને 13:15-15:30 IST
        res = df.resample("4h", origin="start_day", offset="1h15min").agg(
            {"Open": "first", "High": "max", "Low": "min", "Close": "last"}
        )
    else:
        df.index = df.index.tz_convert("UTC")
        res = df.resample("4h").agg(
            {"Open": "first", "High": "max", "Low": "min", "Close": "last"}
        )
    return res.dropna(subset=["Open", "High", "Low", "Close"])


def df_to_candles(df, tf_minutes, is_dw=False, tz_name="UTC"):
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
        close_ms = open_ms + tf_minutes * 60 * 1000
        if is_dw:
            bar_date = idx[i].date()
            if tf_minutes == 1440 and bar_date >= today_local:
                continue
            if tf_minutes == 10080 and bar_date >= curr_week_start:
                continue
        else:
            if close_ms > now_ms:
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


def scan_yf_group(tickers, name_map, fvg_tfs, is_nse, state):
    if not tickers:
        return []
    tz_name = "Asia/Kolkata" if is_nse else "America/New_York"
    all_alerts = []

    for i in range(0, len(tickers), BATCH_SIZE):
        batch = tickers[i:i + BATCH_SIZE]
        is_single = len(batch) == 1
        try:
            d15 = yf.download(batch, period="15d", interval="15m", group_by="ticker", progress=False, auto_adjust=False)
            d1h = yf.download(batch, period="60d", interval="1h", group_by="ticker", progress=False, auto_adjust=False) if ("1h" in fvg_tfs or "4h" in fvg_tfs) else None
            d1d = yf.download(batch, period="1y", interval="1d", group_by="ticker", progress=False, auto_adjust=False) if "1d" in fvg_tfs else None
            d1w = yf.download(batch, period="3y", interval="1wk", group_by="ticker", progress=False, auto_adjust=False) if "1w" in fvg_tfs else None
        except Exception as e:
            print(f"Batch download error: {e}")
            continue

        for t in batch:
            try:
                c15 = df_to_candles(extract_df(d15, t, is_single), 15, False, tz_name)
                if len(c15) < 5:
                    continue
                tf_map = {}
                if "15m" in fvg_tfs:
                    tf_map["15m"] = c15
                if "1h" in fvg_tfs or "4h" in fvg_tfs:
                    df1h = extract_df(d1h, t, is_single)
                    if "1h" in fvg_tfs:
                        tf_map["1h"] = df_to_candles(df1h, 60, False, tz_name)
                    if "4h" in fvg_tfs:
                        tf_map["4h"] = df_to_candles(resample_4h(df1h, is_nse), 240, False, tz_name)
                if "1d" in fvg_tfs:
                    tf_map["1d"] = df_to_candles(extract_df(d1d, t, is_single), 1440, True, tz_name)
                if "1w" in fvg_tfs:
                    tf_map["1w"] = df_to_candles(extract_df(d1w, t, is_single), 10080, True, tz_name)

                label = name_map.get(t, t.replace(".NS", ""))
                all_alerts.extend(evaluate_symbol(t, label, c15, tf_map, state))
            except Exception as e:
                print(f"Error on {t}: {e}")

    return all_alerts


def main():
    state = load_state()

    # 1. Crypto (24x7)
    crypto_alerts = []
    for sym in CRYPTO_SYMBOLS:
        try:
            c15 = fetch_binance_klines(sym, "15m", limit=400)
            tf_map = {tf: (c15 if tf == "15m" else fetch_binance_klines(sym, tf, limit=200)) for tf in CRYPTO_FVG_TFS}
            crypto_alerts.extend(evaluate_symbol(sym, sym, c15, tf_map, state))
        except Exception as e:
            print(f"Crypto error {sym}: {e}")
    if crypto_alerts:
        send_telegram("🪙 <b>CRYPTO MTF FVG ALERT (15m)</b>\n\n" + "\n\n".join(crypto_alerts))

    # 2. Gold & Crude (Mon-Fri)
    if is_commodity_open():
        comm_alerts = scan_yf_group(
            list(COMMODITY_SYMBOLS.keys()), COMMODITY_SYMBOLS, COMMODITY_FVG_TFS, False, state
        )
        if comm_alerts:
            send_telegram("🛢️ <b>GOLD / CRUDE MTF FVG ALERT (15m)</b>\n\n" + "\n\n".join(comm_alerts))

    # 3. NSE F&O Shares (Mon-Fri, 9:20 AM - 3:45 PM IST)
    if is_nse_open():
        nse_tickers = load_nse_symbols()
        nse_names = {"^NSEI": "NIFTY 50", "^NSEBANK": "BANK NIFTY"}
        nse_alerts = scan_yf_group(nse_tickers, nse_names, NSE_FVG_TFS, True, state)
        if nse_alerts:
            send_telegram("📈 <b>NSE F&O MTF FVG ALERT (15m)</b>\n\n" + "\n\n".join(nse_alerts))
    if FORCE_RUN and not (crypto_alerts or (is_commodity_open() and comm_alerts) or (is_nse_open() and nse_alerts)):
        send_telegram("✅ <b>FVG Bot ટેસ્ટ સફળ!</b>\nહાલમાં છેલ્લી 15m કેન્ડલમાં કોઈ નવું FVG ટચ નથી.")
        
    save_state(state)
    print("Scan completed successfully.")


if __name__ == "__main__":
    main()
