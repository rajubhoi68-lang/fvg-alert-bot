import gc
import html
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
MAX_NSE_SYMBOLS = 50                 # Render 512MB RAM માટે સેફ લિમિટ (વધુ સ્ટોક્સ માટે 100/200 કરી શકો)

FVG_TFS = ["4h", "1d", "1w"]         # ફક્ત 4H, D અને W FVG
CHANGE_LVL = True                    # Price touch સાથે બોક્સ લેવલ બદલવું (pmk07 મુજબ)
ALERT_ON_RETEST = False              # False = ફક્ત ફર્સ્ટ ટચ (જ્યારે FVG નો કલર બદલાય ત્યારે જ)

LOOP_SLEEP_SECONDS = 60              # દર 60 સેકન્ડે લૂપ ચેક
YF_FALLBACK_SECONDS = 300            # ક્લોઝ વિન્ડો બહાર દર 5 મિનિટે YF બેકઅપ ચેક
REFRESH_DW_MINUTES = 60              # D અને W ડેટા દર 60 મિનિટે રિફ્રેશ (રેટ-લિમિટ અને RAM બચાવવા)
BATCH_SIZE = 20

IST = ZoneInfo("Asia/Kolkata")
BINANCE_URL = "https://data-api.binance.vision/api/v3/klines"

app = Flask(__name__)

STATUS = {
    "mode": "1H Confirm (4H/D/W FVG Touch + Color Change → Next 1H Green/Red Close)",
    "started_at": datetime.now(IST).strftime("%d-%b %I:%M:%S %p IST"),
    "last_scan": "Starting...",
    "symbols_monitored": 0,
    "untested_boxes": 0,
    "pending_confirmations": 0,
    "alerts_sent": 0,
}


# ================= ટાઇમ અને હેલ્પર્સ =================
def is_nse_open():
    now = datetime.now(IST)
    if now.weekday() >= 5:
        return False
    mins = now.hour * 60 + now.minute
    # 15:30 PM વાળી છેલ્લી NSE કેન્ડલ કવર કરવા 15:40 સુધી ચાલુ રાખ્યું છે
    return (9 * 60 + 15) <= mins <= (15 * 60 + 40)


def is_commodity_open():
    now = datetime.now(IST)
    if now.weekday() == 5 and now.hour >= 4:
        return False
    if now.weekday() == 6:
        return False
    return True


def is_nse_close_window():
    now = datetime.now(IST)
    # NSE 1H કેન્ડલ :15 પર અને છેલ્લી કેન્ડલ 15:30 IST પર ક્લોઝ થાય છે
    return (15 <= now.minute <= 25) or (now.hour == 15 and 30 <= now.minute <= 40)


def is_commodity_close_window():
    now = datetime.now(IST)
    # NY 1H કેન્ડલ IST મુજબ :30 પર ક્લોઝ થાય છે
    return 30 <= now.minute <= 40


def tf_label(tf):
    mapping = {"4h": "4H", "1d": "D", "1w": "W"}
    return mapping.get(tf.lower(), tf.upper())


def prune_alerted_ids(alerted_ids):
    cutoff = int(time.time()) - (30 * 24 * 3600)
    expired = [k for k, v in alerted_ids.items() if v < cutoff]
    for k in expired:
        del alerted_ids[k]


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
    if not symbols:
        return DEFAULT_NSE
    return symbols[:MAX_NSE_SYMBOLS] if MAX_NSE_SYMBOLS else symbols


def send_telegram(msg):
    if not BOT_TOKEN or not CHAT_ID:
        print("Telegram Token/Chat ID સેટ નથી:\n", msg, flush=True)
        return False
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    chunks = []
    remaining = msg
    while len(remaining) > 3500:
        split_at = remaining.rfind("\n", 0, 3500)
        if split_at == -1:
            split_at = 3500
        chunks.append(remaining[:split_at])
        remaining = remaining[split_at:].lstrip()
    if remaining:
        chunks.append(remaining)

    try:
        for chunk in chunks:
            r = requests.post(
                url,
                json={"chat_id": CHAT_ID, "text": chunk, "parse_mode": "HTML"},
                timeout=20,
            )
            r.raise_for_status()
            time.sleep(0.3)
        return True
    except Exception as e:
        print(f"Telegram Error: {e}", flush=True)
        return False


# ================= FVG કોર લોજિક (pmk07 + 1H કન્ફર્મેશન) =================
def find_fvgs(symbol, candles, tf):
    boxes = []
    for i in range(2, len(candles)):
        c0 = candles[i - 2]
        c2 = candles[i]
        if c2["low"] > c0["high"]:
            boxes.append({
                "id": f"{symbol}_{tf}_BULL_{c2['close_time']}",
                "tf": tf,
                "type": "BULL",
                "top": c2["low"],
                "bottom": c0["high"],
                "formed_at": c2["close_time"],
                "tested": False,
                "alive": True,
                "idx": i,
                "touch_pos": None,
                "touch_zone": None,
                "touch_time": None,
            })
        elif c0["low"] > c2["high"]:
            boxes.append({
                "id": f"{symbol}_{tf}_BEAR_{c2['close_time']}",
                "tf": tf,
                "type": "BEAR",
                "top": c0["low"],
                "bottom": c2["high"],
                "formed_at": c2["close_time"],
                "tested": False,
                "alive": True,
                "idx": i,
                "touch_pos": None,
                "touch_zone": None,
                "touch_time": None,
            })
    return boxes


def replay_htf_candle(box, candle):
    """1H હિસ્ટ્રી પહેલાના જૂના HTF કેન્ડલ્સ માટે બોક્સની સ્થિતિ અપડેટ કરો."""
    if not box["alive"]:
        return
    if box["type"] == "BULL":
        if candle["low"] < box["bottom"]:
            box["alive"] = False
        elif candle["low"] < box["top"]:
            if CHANGE_LVL:
                box["top"] = candle["low"]
            box["tested"] = True
    else:
        if candle["high"] > box["top"]:
            box["alive"] = False
        elif candle["high"] > box["bottom"]:
            if CHANGE_LVL:
                box["bottom"] = candle["high"]
            box["tested"] = True


def evaluate_symbol_1h(symbol_key, display_name, candles_1h, tf_candles_map, last_closed_ts, alerted_ids, allow_alert):
    if len(candles_1h) < 5:
        return [], None, 0, 0, []

    latest_close_ts = candles_1h[-1]["close_time"]
    prev_ts = last_closed_ts.get(symbol_key, 0)

    # સ્ટાર્ટઅપ પર જૂના એલર્ટ એકસાથે ન આવે તે માટે ફક્ત બેઝલાઇન સેટ કરો
    if not allow_alert or prev_ts == 0:
        target_positions = set()
    else:
        target_positions = {
            pos for pos, c in enumerate(candles_1h) if c["close_time"] > prev_ts
        }

    first_1h_open = candles_1h[0]["open_time"]

    # 1) 4H, D, W ના FVG શોધો અને 1H હિસ્ટ્રી પહેલાનો ભાગ રિપ્લે કરો
    all_boxes = []
    for tf, tf_candles in tf_candles_map.items():
        if len(tf_candles) < 3:
            continue
        for box in find_fvgs(symbol_key, tf_candles, tf):
            for c in tf_candles[box["idx"] + 1:]:
                if c["open_time"] < first_1h_open:
                    replay_htf_candle(box, c)
                    if not box["alive"]:
                        break
            if box["alive"]:
                all_boxes.append(box)

    # 2) બધી ક્લોઝ થયેલી 1H કેન્ડલ્સ પર ટચ + તરત પછીની કેન્ડલનું ગ્રીન/રેડ કન્ફર્મેશન ચેક
    alerts = []
    triggered_ids = []
    safe_name = html.escape(display_name)

    for pos, c1h in enumerate(candles_1h):
        hits = []
        is_green = c1h["close"] > c1h["open"]
        is_red = c1h["close"] < c1h["open"]

        for box in all_boxes:
            if not box["alive"] or c1h["open_time"] <= box["formed_at"]:
                continue

            # A) આખો FVG બ્રેક/ઇનવેલિડેટ થાય તો બોક્સ ડિલીટ (એલર્ટ નહીં)
            if (box["type"] == "BULL" and c1h["low"] < box["bottom"]) or (
                box["type"] == "BEAR" and c1h["high"] > box["top"]
            ):
                box["alive"] = False
                box["touch_pos"] = None
                continue

            # B) ટચ થયેલી 1H કેન્ડલ પછીની તરતની 1H કેન્ડલ પર ગ્રીન/રેડ ક્લોઝ ચેક
            if box["touch_pos"] == pos - 1:
                confirmed = (box["type"] == "BULL" and is_green) or (
                    box["type"] == "BEAR" and is_red
                )
                if confirmed and pos in target_positions and box["id"] not in alerted_ids:
                    z_bot, z_top = box["touch_zone"] or (box["bottom"], box["top"])
                    t_str = (
                        datetime.fromtimestamp(box["touch_time"] / 1000, IST).strftime("%d-%b %I:%M %p")
                        if box["touch_time"]
                        else "-"
                    )
                    if box["type"] == "BULL":
                        hits.append(
                            f"  • <b>{tf_label(box['tf'])} 🟢 Bull FVG</b> "
                            f"(Touch {t_str} → 1H Green Close)\n"
                            f"    Zone: {z_bot:,.2f} - {z_top:,.2f}"
                        )
                    else:
                        hits.append(
                            f"  • <b>{tf_label(box['tf'])} 🔴 Bear FVG</b> "
                            f"(Touch {t_str} → 1H Red Close)\n"
                            f"    Zone: {z_bot:,.2f} - {z_top:,.2f}"
                        )
                    triggered_ids.append(box["id"])
                # કન્ફર્મેશન કેન્ડલ ચેક થઈ ગયા પછી રીસેટ (ડોજી/ઊંધો કલર હોય તો કેન્સલ)
                box["touch_pos"] = None

            # C) હાલની 1H કેન્ડલ ફ્રેશ FVG ને ટચ કરે તો કલર બદલાયો માની ટચ નોંધો
            touched_now = (box["type"] == "BULL" and c1h["low"] < box["top"]) or (
                box["type"] == "BEAR" and c1h["high"] > box["bottom"]
            )
            if touched_now:
                orig_b, orig_t = box["bottom"], box["top"]
                if CHANGE_LVL:
                    if box["type"] == "BULL":
                        box["top"] = c1h["low"]
                    else:
                        box["bottom"] = c1h["high"]

                if not box["tested"]:
                    box["tested"] = True
                    box["touch_pos"] = pos
                    box["touch_zone"] = (orig_b, orig_t)
                    box["touch_time"] = c1h["open_time"]
                elif ALERT_ON_RETEST:
                    box["touch_pos"] = pos
                    box["touch_zone"] = (orig_b, orig_t)
                    box["touch_time"] = c1h["open_time"]

        if hits:
            ctime = datetime.fromtimestamp(c1h["open_time"] / 1000, IST).strftime("%d-%b %I:%M %p IST")
            alerts.append(
                f"<b>{safe_name}</b> | 1H Close: <b>{c1h['close']:,.2f}</b> ({ctime})\n"
                + "\n".join(hits)
            )

    last_pos = len(candles_1h) - 1
    untested_count = sum(1 for b in all_boxes if b["alive"] and not b["tested"])
    pending_count = sum(1 for b in all_boxes if b["alive"] and b["touch_pos"] == last_pos)

    return alerts, latest_close_ts, untested_count, pending_count, triggered_ids


# ================= ડેટા ફેચિંગ (Binance & yfinance) =================
def fetch_binance(symbol, interval, limit=250):
    r = requests.get(
        BINANCE_URL,
        params={"symbol": symbol, "interval": interval, "limit": limit},
        timeout=15,
    )
    r.raise_for_status()
    now_ms = int(time.time() * 1000)
    out = []
    for k in r.json():
        if int(k[6]) < now_ms:  # ફક્ત ક્લોઝ થયેલી કેન્ડલ
            out.append({
                "open_time": int(k[0]),
                "open": float(k[1]),
                "high": float(k[2]),
                "low": float(k[3]),
                "close": float(k[4]),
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


def df_to_candles(df, tf_minutes, is_dw=False, tz_name="UTC", is_nse=False):
    if df is None or df.empty:
        return []
    now_ms = int(time.time() * 1000)
    local_tz = ZoneInfo(tz_name)
    now_local = datetime.now(local_tz)
    today_local = now_local.date()
    curr_week_start = today_local - timedelta(days=today_local.weekday())
    nse_done_today = is_nse and ((now_local.hour * 60 + now_local.minute) >= (15 * 60 + 30))

    idx = df.index
    if idx.tz is None:
        idx = idx.tz_localize(local_tz)
    idx_utc = idx.tz_convert("UTC")
    idx_local = idx_utc.tz_convert(local_tz)

    candles = []
    for i in range(len(df)):
        open_ms = int(idx_utc[i].timestamp() * 1000)
        bar_local = idx_local[i]

        # NSE ની છેલ્લી 1H (15:15-15:30) અને 4H (13:15-15:30) કેન્ડલનો સાચો ક્લોઝ ટાઇમ
        dur_mins = tf_minutes
        if is_nse and not is_dw:
            if tf_minutes == 60 and bar_local.hour == 15 and bar_local.minute == 15:
                dur_mins = 15
            elif tf_minutes == 240 and bar_local.hour == 13 and bar_local.minute == 15:
                dur_mins = 135

        close_ms = open_ms + dur_mins * 60 * 1000 - 1

        if is_dw:
            bar_date = bar_local.date()
            if tf_minutes == 1440:
                if bar_date > today_local:
                    continue
                if bar_date == today_local and not nse_done_today:
                    continue
            if tf_minutes == 10080 and bar_date >= curr_week_start:
                continue
        else:
            if close_ms >= now_ms:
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


def scan_crypto(last_closed_ts, alerted_ids, allow_alert):
    alerts = []
    pending_ts = {}
    pending_ids = []
    stats = {}

    for sym in CRYPTO_SYMBOLS:
        try:
            c1h = fetch_binance(sym, "1h", limit=500)
            tf_map = {tf: fetch_binance(sym, tf, limit=250) for tf in FVG_TFS}
            sym_alerts, latest_ts, untested, pending, trig_ids = evaluate_symbol_1h(
                sym, sym, c1h, tf_map, last_closed_ts, alerted_ids, allow_alert
            )
            if latest_ts is not None:
                pending_ts[sym] = latest_ts
                stats[sym] = (untested, pending)
            alerts.extend(sym_alerts)
            pending_ids.extend(trig_ids)
        except Exception as e:
            print(f"Crypto error {sym}: {e}", flush=True)

    if alerts:
        msg = "🪙 <b>CRYPTO 1H FVG CONFIRM ALERT</b>\n\n" + "\n\n".join(alerts)
        if send_telegram(msg):
            STATUS["alerts_sent"] += len(alerts)
            for k, v in pending_ts.items():
                last_closed_ts[k] = v
            now_sec = int(time.time())
            for bid in pending_ids:
                alerted_ids[bid] = now_sec
    else:
        for k, v in pending_ts.items():
            last_closed_ts[k] = v

    return stats


def scan_yf_group(tickers, name_map, is_nse, header, htf_cache, last_closed_ts, alerted_ids, allow_alert):
    if not tickers:
        return {}
    tz_name = "Asia/Kolkata" if is_nse else "America/New_York"
    alerts = []
    pending_ts = {}
    pending_ids = []
    stats = {}
    now = time.time()

    for i in range(0, len(tickers), BATCH_SIZE):
        batch = tickers[i:i + BATCH_SIZE]
        is_single = len(batch) == 1
        need_dw = [
            t for t in batch
            if (t not in htf_cache) or (now - htf_cache[t]["fetched_at"] >= REFRESH_DW_MINUTES * 60)
        ]

        try:
            d1h = yf.download(batch, period="60d", interval="1h", group_by="ticker", progress=False, auto_adjust=False)
            d1d = yf.download(need_dw, period="1y", interval="1d", group_by="ticker", progress=False, auto_adjust=False) if need_dw else None
            d1w = yf.download(need_dw, period="3y", interval="1wk", group_by="ticker", progress=False, auto_adjust=False) if need_dw else None
        except Exception as e:
            print(f"YF batch error: {e}", flush=True)
            continue

        is_single_dw = len(need_dw) == 1

        for t in batch:
            try:
                if t in need_dw:
                    c1d = df_to_candles(extract_df(d1d, t, is_single_dw), 1440, True, tz_name, is_nse=is_nse)
                    c1w = df_to_candles(extract_df(d1w, t, is_single_dw), 10080, True, tz_name, is_nse=is_nse)
                    prev = htf_cache.get(t, {})
                    htf_cache[t] = {
                        "1d": c1d if c1d else prev.get("1d", []),
                        "1w": c1w if c1w else prev.get("1w", []),
                        "fetched_at": now,
                    }

                df1h = extract_df(d1h, t, is_single)
                c1h = df_to_candles(df1h, 60, False, tz_name, is_nse=is_nse)
                if len(c1h) < 5:
                    continue

                cached_dw = htf_cache.get(t, {})
                tf_map = {
                    "4h": df_to_candles(resample_4h(df1h, is_nse), 240, False, tz_name, is_nse=is_nse),
                    "1d": cached_dw.get("1d", []),
                    "1w": cached_dw.get("1w", []),
                }

                label = name_map.get(t, t.replace(".NS", ""))
                sym_alerts, latest_ts, untested, pending, trig_ids = evaluate_symbol_1h(
                    t, label, c1h, tf_map, last_closed_ts, alerted_ids, allow_alert
                )
                if latest_ts is not None:
                    pending_ts[t] = latest_ts
                    stats[t] = (untested, pending)
                alerts.extend(sym_alerts)
                pending_ids.extend(trig_ids)
            except Exception as e:
                print(f"Ticker error {t}: {e}", flush=True)

        gc.collect()

    if alerts:
        msg = f"{header}\n\n" + "\n\n".join(alerts)
        if send_telegram(msg):
            STATUS["alerts_sent"] += len(alerts)
            for k, v in pending_ts.items():
                last_closed_ts[k] = v
            now_sec = int(time.time())
            for bid in pending_ids:
                alerted_ids[bid] = now_sec
    else:
        for k, v in pending_ts.items():
            last_closed_ts[k] = v

    return stats


def update_status_totals(sym_stats):
    STATUS["symbols_monitored"] = len(sym_stats)
    STATUS["untested_boxes"] = sum(v[0] for v in sym_stats.values())
    STATUS["pending_confirmations"] = sum(v[1] for v in sym_stats.values())
    STATUS["last_scan"] = datetime.now(IST).strftime("%d-%b %I:%M:%S %p IST")


def scanner_loop():
    alerted_ids = {}
    last_closed_ts = {}
    htf_cache = {}
    sym_stats = {}

    last_comm_scan = 0
    last_nse_scan = 0
    startup_done = False

    while True:
        try:
            now = time.time()
            allow_alert = startup_done

            # 1. Crypto (24x7)
            sym_stats.update(scan_crypto(last_closed_ts, alerted_ids, allow_alert))

            # 2. Gold & Crude Oil (NY 1H close :30 IST)
            if is_commodity_open() and (
                not startup_done
                or is_commodity_close_window()
                or (now - last_comm_scan >= YF_FALLBACK_SECONDS)
            ):
                sym_stats.update(
                    scan_yf_group(
                        list(COMMODITY_SYMBOLS.keys()),
                        COMMODITY_SYMBOLS,
                        False,
                        "🛢️ <b>GOLD / CRUDE 1H FVG CONFIRM ALERT</b>",
                        htf_cache,
                        last_closed_ts,
                        alerted_ids,
                        allow_alert,
                    )
                )
                last_comm_scan = now

            # 3. NSE F&O Shares (NSE 1H close :15 IST અને 15:30 IST)
            if is_nse_open() and (
                not startup_done
                or is_nse_close_window()
                or (now - last_nse_scan >= YF_FALLBACK_SECONDS)
            ):
                nse_names = {"^NSEI": "NIFTY 50", "^NSEBANK": "BANK NIFTY"}
                sym_stats.update(
                    scan_yf_group(
                        load_nse_symbols(),
                        nse_names,
                        True,
                        "📈 <b>NSE 1H FVG CONFIRM ALERT</b>",
                        htf_cache,
                        last_closed_ts,
                        alerted_ids,
                        allow_alert,
                    )
                )
                last_nse_scan = now

            prune_alerted_ids(alerted_ids)
            update_status_totals(sym_stats)

            if not startup_done:
                startup_done = True
                send_telegram(
                    f"✅ <b>Render 1H FVG Confirmation Bot ચાલુ થઈ ગયું!</b>\n"
                    f"Condition: 4H / D / W FVG Touch + Color Change → Next 1H Green/Red Close\n"
                    f"Symbols: {STATUS['symbols_monitored']} | Untested: {STATUS['untested_boxes']} | "
                    f"Waiting Next 1H: {STATUS['pending_confirmations']}"
                )
        except Exception as e:
            print(f"Loop error: {e}", flush=True)

        time.sleep(LOOP_SLEEP_SECONDS)


# ================= Flask વેબ રૂટ્સ =================
@app.route("/")
def home():
    return jsonify({"status": "running", **STATUS}), 200


@app.route("/health")
def health():
    return "OK", 200


@app.route("/test")
def test_alert():
    ok = send_telegram(
        f"✅ <b>Render 1H FVG ટેસ્ટ સફળ!</b>\n"
        f"Mode: 4H/D/W FVG → Next 1H Green/Red Close\n"
        f"Symbols: {STATUS['symbols_monitored']} | Untested: {STATUS['untested_boxes']}\n"
        f"Waiting Next 1H: {STATUS['pending_confirmations']}\n"
        f"Last Scan: {STATUS['last_scan']}"
    )
    return jsonify({"telegram_sent": ok, **STATUS}), 200


_started = False
_lock = threading.Lock()


def start_scanner_once():
    global _started
    with _lock:
        if not _started:
            _started = True
            threading.Thread(target=scanner_loop, daemon=True).start()


start_scanner_once()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 10000)))
