import csv
import gc
import html
import io
import os
import threading
import time
import uuid
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

try:
    import fcntl
except ImportError:
    fcntl = None

from flask import Flask, jsonify
import pandas as pd
import requests
import yfinance as yf

# ================= સેટિંગ્સ (ફક્ત NSE F&O સ્ટોક્સ) =================
BOT_TOKEN = os.environ.get("TELEGRAM_TOKEN", "")
CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "")

NSE_STOCKS_FILE = "nse_stocks.txt"
NSE_FNO_CSV_URL = "https://nsearchives.nseindia.com/content/fo/fo_mktlots.csv"
AUTO_FETCH_NSE_FNO = True        # NSE CSV ફેઇલ/બ્લોક થાય તો 10 સેકન્ડમાં nse_stocks.txt પર આવી જશે
REFRESH_FNO_LIST_HOURS = 24
MAX_NSE_SYMBOLS = None           # None = બધા NSE F&O સ્ટોક્સ સ્કેન થશે

FVG_TFS = ["4h", "1d", "1w"]     # ફક્ત 4H, D અને W FVG
CHANGE_LVL = True                # Price touch સાથે બોક્સ લેવલ બદલવું (pmk07 મુજબ)
ALERT_ON_RETEST = False          # False = ફક્ત ફ્રેશ ટચ (કલર બદલાય ત્યારે જ)

LOOP_SLEEP_SECONDS = 60          # લૂપ ચેક ઇન્ટરવલ
CLOSE_WINDOW_COOLDOWN = 90       # 1H ક્લોઝ વિન્ડોમાં દર 90 સેકન્ડે સ્કેન
OFF_WINDOW_COOLDOWN = 600        # બાકીના માર્કેટ સમયમાં દર 10 મિનિટે બેકઅપ સ્કેન
REFRESH_DW_HOURS = 6             # D અને W ડેટા દર 6 કલાકે રિફ્રેશ
BATCH_SIZE = 10                  # Render 512MB RAM માટે સુરક્ષિત બેચ સાઇઝ

INDEX_SYMBOLS = {
    "NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY",
    "NIFTYNXT50", "NIFTYFPI", "INDIAVIX",
}
DEFAULT_NSE = [
    "RELIANCE.NS", "HDFCBANK.NS", "ICICIBANK.NS", "SBIN.NS", "INFY.NS",
    "TCS.NS", "LT.NS", "AXISBANK.NS", "KOTAKBANK.NS", "BHARTIARTL.NS",
]

IST = ZoneInfo("Asia/Kolkata")
INSTANCE_ID = uuid.uuid4().hex[:4].upper()
LOCK_FILE_PATH = "/tmp/fvg_scanner.lock"

app = Flask(__name__)

ACTIVE_SYMBOLS = []
STATUS = {
    "instance_id": INSTANCE_ID,
    "mode": "NSE F&O Stocks Only — 1H Confirm (4H/D/W FVG Touch + Color Change → Next 1H Green/Red Close)",
    "started_at": datetime.now(IST).strftime("%d-%b %I:%M:%S %p IST"),
    "last_scan": "Starting...",
    "scan_progress": "Initializing...",
    "symbols_source": "Loading...",
    "symbols_monitored": 0,
    "untested_boxes": 0,
    "pending_confirmations": 0,
    "alerts_sent": 0,
    "last_error": None,
}


# ================= ટાઇમ અને F&O લિસ્ટ હેલ્પર્સ =================
def is_nse_open():
    now = datetime.now(IST)
    if now.weekday() >= 5:
        return False
    mins = now.hour * 60 + now.minute
    return (9 * 60 + 15) <= mins <= (15 * 60 + 40)


def is_nse_close_window():
    now = datetime.now(IST)
    # NSE 1H કેન્ડલ દર કલાકની :15 પર અને છેલ્લી 15:30 IST પર ક્લોઝ થાય છે
    return (15 <= now.minute <= 25) or (now.hour == 15 and 30 <= now.minute <= 40)


def tf_label(tf):
    mapping = {"4h": "4H", "1d": "D", "1w": "W"}
    return mapping.get(tf.lower(), tf.upper())


def prune_alerted_ids(alerted_ids):
    cutoff = int(time.time()) - (30 * 24 * 3600)
    expired = [k for k, v in alerted_ids.items() if v < cutoff]
    for k in expired:
        del alerted_ids[k]


def fetch_nse_fno_from_web():
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
        ),
        "Accept": "text/csv,text/plain,*/*",
        "Referer": "https://www.nseindia.com/",
    }
    r = requests.get(NSE_FNO_CSV_URL, headers=headers, timeout=(5, 10))
    r.raise_for_status()

    symbols = []
    seen = set()
    reader = csv.reader(io.StringIO(r.text))
    for row in reader:
        if len(row) < 3:
            continue
        sym = row[1].replace("\ufeff", "").strip().upper()
        if (
            not sym
            or sym == "SYMBOL"
            or " " in sym
            or sym in INDEX_SYMBOLS
            or sym.startswith("NIFTY")
            or sym == "TATAMOTORS"
        ):
            continue
        has_valid_lot = any(
            cell.strip().replace(",", "").isdigit()
            and int(cell.strip().replace(",", "")) > 0
            for cell in row[2:]
        )
        if not has_valid_lot:
            continue
        ticker = f"{sym}.NS"
        if ticker not in seen:
            seen.add(ticker)
            symbols.append(ticker)

    if len(symbols) < 100:
        raise ValueError(f"Unexpectedly small NSE F&O list: {len(symbols)}")

    symbols.sort()
    return symbols[:MAX_NSE_SYMBOLS] if MAX_NSE_SYMBOLS else symbols


def load_nse_symbols_from_file():
    if not os.path.exists(NSE_STOCKS_FILE):
        return DEFAULT_NSE
    symbols = []
    seen = set()
    with open(NSE_STOCKS_FILE, "r", encoding="utf-8", errors="ignore") as f:
        for line in f:
            s = line.replace("\ufeff", "").strip().upper()
            if not s or s.startswith("#") or s.startswith("^"):
                continue
            base = s[:-3] if s.endswith(".NS") else s
            if base in INDEX_SYMBOLS or base.startswith("NIFTY") or base == "TATAMOTORS":
                continue
            ticker = f"{base}.NS"
            if ticker not in seen:
                seen.add(ticker)
                symbols.append(ticker)
    if not symbols:
        return DEFAULT_NSE
    return symbols[:MAX_NSE_SYMBOLS] if MAX_NSE_SYMBOLS else symbols


def refresh_fno_symbols(current_symbols):
    if AUTO_FETCH_NSE_FNO:
        STATUS["symbols_source"] = "Fetching NSE CSV..."
        try:
            web_syms = fetch_nse_fno_from_web()
            STATUS["symbols_source"] = f"NSE Official CSV ({len(web_syms)} stocks)"
            return web_syms
        except Exception as e:
            STATUS["last_error"] = f"NSE CSV fallback: {e}"
            print(f"[{INSTANCE_ID}] NSE CSV auto-fetch failed ({e}); using {NSE_STOCKS_FILE}", flush=True)

    file_syms = load_nse_symbols_from_file()
    if file_syms:
        STATUS["symbols_source"] = f"{NSE_STOCKS_FILE} ({len(file_syms)} stocks)"
        return file_syms
    return current_symbols or DEFAULT_NSE


def send_telegram(msg):
    if not BOT_TOKEN or not CHAT_ID:
        STATUS["last_error"] = "TELEGRAM_TOKEN or TELEGRAM_CHAT_ID missing"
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
                timeout=(5, 15),
            )
            r.raise_for_status()
            time.sleep(0.3)
        return True
    except Exception as e:
        STATUS["last_error"] = f"Telegram Error: {e}"
        print(f"[{INSTANCE_ID}] Telegram Error: {e}", flush=True)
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

    if not allow_alert or prev_ts == 0:
        target_positions = set()
    else:
        target_positions = {
            pos for pos, c in enumerate(candles_1h) if c["close_time"] > prev_ts
        }

    first_1h_open = candles_1h[0]["open_time"]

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

            if (box["type"] == "BULL" and c1h["low"] < box["bottom"]) or (
                box["type"] == "BEAR" and c1h["high"] > box["top"]
            ):
                box["alive"] = False
                box["touch_pos"] = None
                continue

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
                box["touch_pos"] = None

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


# ================= ડેટા ફેચિંગ (yfinance — NSE) =================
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


def resample_4h_nse(df_1h):
    if df_1h is None or df_1h.empty:
        return pd.DataFrame()
    df = df_1h.copy()
    if df.index.tz is None:
        df.index = df.index.tz_localize("UTC")
    df.index = df.index.tz_convert(IST)
    res = df.resample("4h", origin="start_day", offset="1h15min").agg(
        {"Open": "first", "High": "max", "Low": "min", "Close": "last"}
    )
    return res.dropna(subset=["Open", "High", "Low", "Close"])


def df_to_candles_nse(df, tf_minutes, is_dw=False):
    if df is None or df.empty:
        return []
    now_ms = int(time.time() * 1000)
    now_ist = datetime.now(IST)
    today_ist = now_ist.date()
    curr_week_start = today_ist - timedelta(days=today_ist.weekday())
    nse_done_today = (now_ist.hour * 60 + now_ist.minute) >= (15 * 60 + 30)

    idx = df.index
    if idx.tz is None:
        idx = idx.tz_localize(IST)
    idx_utc = idx.tz_convert("UTC")
    idx_ist = idx_utc.tz_convert(IST)

    candles = []
    for i in range(len(df)):
        open_ms = int(idx_utc[i].timestamp() * 1000)
        bar_ist = idx_ist[i]

        dur_mins = tf_minutes
        if not is_dw:
            if tf_minutes == 60 and bar_ist.hour == 15 and bar_ist.minute == 15:
                dur_mins = 15
            elif tf_minutes == 240 and bar_ist.hour == 13 and bar_ist.minute == 15:
                dur_mins = 135

        close_ms = open_ms + dur_mins * 60 * 1000 - 1

        if is_dw:
            bar_date = bar_ist.date()
            if tf_minutes == 1440:
                if bar_date > today_ist:
                    continue
                if bar_date == today_ist and not nse_done_today:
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


def scan_nse_fno(tickers, htf_cache, last_closed_ts, alerted_ids, allow_alert):
    if not tickers:
        return {}
    alerts = []
    pending_ts = {}
    pending_ids = []
    stats = {}
    now = time.time()
    total_batches = (len(tickers) + BATCH_SIZE - 1) // BATCH_SIZE

    for b_idx, i in enumerate(range(0, len(tickers), BATCH_SIZE), start=1):
        batch = tickers[i:i + BATCH_SIZE]
        STATUS["scan_progress"] = f"Batch {b_idx}/{total_batches} ({min(i + BATCH_SIZE, len(tickers))}/{len(tickers)})"
        is_single = len(batch) == 1
        need_dw = [
            t for t in batch
            if (t not in htf_cache) or (now - htf_cache[t]["fetched_at"] >= REFRESH_DW_HOURS * 3600)
        ]

        d1h = d1d = d1w = None
        try:
            d1h = yf.download(batch, period="60d", interval="1h", group_by="ticker", progress=False, auto_adjust=False, threads=False)
            if need_dw:
                d1d = yf.download(need_dw, period="1y", interval="1d", group_by="ticker", progress=False, auto_adjust=False, threads=False)
                d1w = yf.download(need_dw, period="3y", interval="1wk", group_by="ticker", progress=False, auto_adjust=False, threads=False)
        except Exception as e:
            STATUS["last_error"] = f"YF batch {b_idx}: {e}"
            print(f"[{INSTANCE_ID}] YF batch error: {e}", flush=True)
            continue

        is_single_dw = len(need_dw) == 1

        for t in batch:
            try:
                if t in need_dw:
                    c1d = df_to_candles_nse(extract_df(d1d, t, is_single_dw), 1440, is_dw=True)
                    c1w = df_to_candles_nse(extract_df(d1w, t, is_single_dw), 10080, is_dw=True)
                    prev = htf_cache.get(t, {})
                    htf_cache[t] = {
                        "1d": c1d if c1d else prev.get("1d", []),
                        "1w": c1w if c1w else prev.get("1w", []),
                        "fetched_at": now,
                    }

                df1h = extract_df(d1h, t, is_single)
                c1h = df_to_candles_nse(df1h, 60, is_dw=False)
                if len(c1h) < 5:
                    continue

                cached_dw = htf_cache.get(t, {})
                tf_map = {
                    "4h": df_to_candles_nse(resample_4h_nse(df1h), 240, is_dw=False),
                    "1d": cached_dw.get("1d", []),
                    "1w": cached_dw.get("1w", []),
                }

                label = t.replace(".NS", "")
                sym_alerts, latest_ts, untested, pending, trig_ids = evaluate_symbol_1h(
                    t, label, c1h, tf_map, last_closed_ts, alerted_ids, allow_alert
                )
                if latest_ts is not None:
                    pending_ts[t] = latest_ts
                    stats[t] = (untested, pending)
                alerts.extend(sym_alerts)
                pending_ids.extend(trig_ids)
            except Exception as e:
                print(f"[{INSTANCE_ID}] Ticker error {t}: {e}", flush=True)

        del d1h, d1d, d1w
        gc.collect()
        time.sleep(0.3)

    STATUS["scan_progress"] = "Idle"

    if alerts:
        msg = f"📈 <b>NSE F&amp;O 1H FVG CONFIRM ALERT</b> <code>[{INSTANCE_ID}]</code>\n\n" + "\n\n".join(alerts)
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


def scanner_loop():
    global ACTIVE_SYMBOLS
    alerted_ids = {}
    last_closed_ts = {}
    htf_cache = {}
    sym_stats = {}

    last_list_refresh = 0
    last_scan_time = 0
    startup_done = False
    boot_notified = False

    while True:
        try:
            now = time.time()

            if (not ACTIVE_SYMBOLS) or (now - last_list_refresh >= REFRESH_FNO_LIST_HOURS * 3600):
                ACTIVE_SYMBOLS = refresh_fno_symbols(ACTIVE_SYMBOLS)
                last_list_refresh = now
                STATUS["symbols_monitored"] = len(ACTIVE_SYMBOLS)

            if not boot_notified:
                boot_notified = True
                send_telegram(
                    f"🚀 <b>NSE F&amp;O 1H FVG Bot શરૂ થઈ ગયું!</b> <code>[{INSTANCE_ID}]</code>\n"
                    f"Condition: 4H / D / W FVG Touch + Color Change → Next 1H Green/Red Close\n"
                    f"List: {STATUS['symbols_source']}\n"
                    f"⏳ પહેલો બેઝલાઇન સ્કેન ચાલુ છે..."
                )

            nse_open = is_nse_open()
            cooldown = CLOSE_WINDOW_COOLDOWN if is_nse_close_window() else OFF_WINDOW_COOLDOWN
            should_scan = (not startup_done) or (nse_open and (now - last_scan_time >= cooldown))

            if should_scan:
                sym_stats = scan_nse_fno(
                    ACTIVE_SYMBOLS, htf_cache, last_closed_ts, alerted_ids, allow_alert=startup_done
                )
                last_scan_time = time.time()
                prune_alerted_ids(alerted_ids)

                STATUS["symbols_monitored"] = len(ACTIVE_SYMBOLS)
                STATUS["untested_boxes"] = sum(v[0] for v in sym_stats.values())
                STATUS["pending_confirmations"] = sum(v[1] for v in sym_stats.values())
                STATUS["last_scan"] = datetime.now(IST).strftime("%d-%b %I:%M:%S %p IST")

                if not startup_done:
                    startup_done = True
                    send_telegram(
                        f"✅ <b>પહેલો સ્કેન પૂરો — લાઇવ એલર્ટ તૈયાર!</b> <code>[{INSTANCE_ID}]</code>\n"
                        f"List: {STATUS['symbols_source']}\n"
                        f"Untested FVG: {STATUS['untested_boxes']} | Waiting Next 1H: {STATUS['pending_confirmations']}"
                    )
            elif not nse_open:
                STATUS["scan_progress"] = "Market Closed"
                STATUS["last_scan"] = f"NSE Closed ({datetime.now(IST).strftime('%d-%b %I:%M %p IST')})"
        except Exception as e:
            STATUS["last_error"] = f"Loop error: {e}"
            print(f"[{INSTANCE_ID}] Loop error: {e}", flush=True)

        time.sleep(LOOP_SLEEP_SECONDS)


# ================= Flask વેબ રૂટ્સ + સિંગલ-ઇન્સ્ટન્સ લોક =================
_scanner_lock_file = None
_started_pid = None
_lock = threading.Lock()


def start_scanner_once():
    global _scanner_lock_file, _started_pid
    with _lock:
        if _scanner_lock_file is not None:
            return
        if fcntl is not None:
            lock_f = None
            try:
                lock_f = open(LOCK_FILE_PATH, "a+")
                fcntl.flock(lock_f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                lock_f.seek(0)
                lock_f.truncate()
                lock_f.write(f"{os.getpid()}:{INSTANCE_ID}\n")
                lock_f.flush()
                _scanner_lock_file = lock_f
                threading.Thread(target=scanner_loop, daemon=True).start()
                print(f"[{INSTANCE_ID}] Scanner started in PID {os.getpid()}", flush=True)
            except OSError:
                if lock_f:
                    lock_f.close()
        else:
            pid = os.getpid()
            if _started_pid != pid:
                _started_pid = pid
                threading.Thread(target=scanner_loop, daemon=True).start()
                print(f"[{INSTANCE_ID}] Scanner started in PID {pid}", flush=True)


@app.before_request
def ensure_scanner_running():
    start_scanner_once()


@app.route("/")
def home():
    return jsonify({"status": "running", **STATUS}), 200


@app.route("/health")
def health():
    return "OK", 200


@app.route("/symbols")
def list_symbols():
    return jsonify({
        "source": STATUS["symbols_source"],
        "count": len(ACTIVE_SYMBOLS),
        "symbols": [s.replace(".NS", "") for s in ACTIVE_SYMBOLS],
    }), 200


@app.route("/test")
def test_alert():
    ok = send_telegram(
        f"✅ <b>NSE F&amp;O 1H FVG ટેસ્ટ સફળ!</b> <code>[{INSTANCE_ID}]</code>\n"
        f"List: {STATUS['symbols_source']}\n"
        f"Progress: {STATUS['scan_progress']}\n"
        f"Untested FVG: {STATUS['untested_boxes']} | Waiting Next 1H: {STATUS['pending_confirmations']}\n"
        f"Last Scan: {STATUS['last_scan']}"
    )
    return jsonify({"telegram_sent": ok, **STATUS}), 200


start_scanner_once()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 10000)), use_reloader=False)
