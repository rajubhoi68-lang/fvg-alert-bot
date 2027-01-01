import os
import io
import time
import fcntl
import logging
import threading
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import requests
import yfinance as yf
from flask import Flask, jsonify

# ============================================================================
# 1. CONFIGURATION (Render Environment Variables)
# ============================================================================
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID   = os.getenv("TELEGRAM_CHAT_ID", "").strip()
SCAN_INTERVAL_SEC  = int(os.getenv("SCAN_INTERVAL_SEC", "300"))  # દર 5 મિનિટે સ્કેન (429 બચાવવા)
BATCH_SIZE         = int(os.getenv("BATCH_SIZE", "20"))          # Render RAM બચાવવા બેચ સાઈઝ
BATCH_DELAY_SEC    = float(os.getenv("BATCH_DELAY_SEC", "2.5"))  # દરેક બેચ વચ્ચે delay
YF_THREADS         = int(os.getenv("YF_THREADS", "4"))           # yfinance>=1.8.0 thread cap
FORCE_SCAN         = os.getenv("FORCE_SCAN", "false").lower() == "true"

# Swastika Signal V1 (1H) Exact Parameters
MAIN_ATR_LEN   = 30
MAIN_MULT      = 6.0
MAIN_MA_LEN    = 100
MAIN_ST_WEIGHT = 0.50

# FVG Timeframes to Track
ACTIVE_FVG_TFS = ("4H", "D", "W")
MAX_FVG_LOOKBACK_DAYS = 180

IST = ZoneInfo("Asia/Kolkata")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("SwastikaFVGBot")

app = Flask(__name__)

try:
    import curl_cffi  # noqa: F401
    HAS_CURL_CFFI = True
except Exception:
    HAS_CURL_CFFI = False

# Live Bot Status (for /status endpoint)
bot_status = {
    "strategy": "NSE F&O 1H Swastika BUY + 4H/D/W FVG Touch (Color Change)",
    "running": False,
    "stage": "starting",
    "last_heartbeat": None,
    "last_scan_start": None,
    "last_scan_end": None,
    "last_scan_duration_sec": 0,
    "fno_symbols_count": 0,
    "nse_source": None,
    "daily_cache_count": 0,
    "yfinance_version": getattr(yf, "__version__", "unknown"),
    "curl_cffi_available": HAS_CURL_CFFI,
    "scan_interval_sec": SCAN_INTERVAL_SEC,
    "batch_size": BATCH_SIZE,
    "last_1h_ok_batches": 0,
    "last_1h_empty_batches": 0,
    "alerts_sent_today": 0,
    "recent_alerts": [],
    "last_error": None,
}

alerted_fvgs = set()
last_alert_reset_date = None
cached_fno_symbols = []
cached_fno_date = None

# Daily (1D) cache: દિવસમાં એક જ વાર ડાઉનલોડ થાય
cached_daily_dfs = {}
cached_daily_date = None


def set_stage(stage: str):
    bot_status["stage"] = stage
    bot_status["last_heartbeat"] = datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S IST")

# Fallback NSE F&O List (જો NSE વેબસાઇટ Render IP બ્લોક કરે તો કામ લાગશે)
FALLBACK_FNO_SYMBOLS = [
    "RELIANCE", "TCS", "HDFCBANK", "ICICIBANK", "INFY", "SBIN", "BHARTIARTL",
    "ITC", "LT", "AXISBANK", "KOTAKBANK", "HINDUNILVR", "BAJFINANCE", "MARUTI",
    "M&M", "SUNPHARMA", "TITAN", "HCLTECH", "NTPC", "ULTRACEMCO", "TATAMOTORS",
    "TATASTEEL", "POWERGRID", "ONGC", "COALINDIA", "JSWSTEEL", "ADANIENT",
    "ADANIPORTS", "BAJAJFINSV", "BAJAJ-AUTO", "ASIANPAINT", "WIPRO", "TECHM",
    "TRENT", "BEL", "HAL", "BHEL", "PFC", "RECLTD", "IRCTC", "DLF", "INDIGO",
    "SHRIRAMFIN", "CHOLAFIN", "JIOFIN", "ZOMATO", "DIVISLAB", "DRREDDY",
    "CIPLA", "LUPIN", "AUROPHARMA", "APOLLOHOSP", "EICHERMOT", "HEROMOTOCO",
    "TVSMOTOR", "HINDALCO", "VEDL", "NMDC", "NATIONALUM", "SAIL", "BPCL",
    "IOC", "GAIL", "IGL", "MGL", "TATAPOWER", "ADANIGREEN", "ADANIENSOL",
    "BANKBARODA", "PNB", "CANBK", "UNIONBANK", "INDUSINDBK", "FEDERALBNK",
    "IDFCFIRSTB", "RBLBANK", "AUBANK", "BANDHANBNK", "HDFCLIFE", "SBILIFE",
    "ICICIPRULI", "ICICIGI", "MUTHOOTFIN", "MANAPPURAM", "LICHSGFIN", "CANFINHOME",
    "PERSISTENT", "COFORGE", "LTIM", "MPHASIS", "KPITTECH", "TATAELXSI",
    "DIXON", "POLYCAB", "HAVELLS", "VOLTAS", "BLUESTARCO", "CUMMINSIND",
    "SIEMENS", "ABB", "CGPOWER", "BHARATFORG", "MOTHERSON", "ASHOKLEY",
    "ESCORTS", "EXIDEIND", "AMARAJABAT", "BALKRISIND", "MRF", "APOLLOTYRE",
    "GRASIM", "AMBUJACEM", "ACC", "SHREECEM", "DALBHARAT", "PIDILITIND",
    "SRF", "PIIND", "UPL", "CHAMBLFERT", "TATACHEM", "DEEPAKNTR", "NAVINFLUOR",
    "BRITANNIA", "NESTLEIND", "TATACONSUM", "DABUR", "MARICO", "GODREJCP",
    "COLPAL", "UBL", "UNITDSPR", "INDHOTEL", "JUBLFOOD", "PAGEIND", "ABFRL",
    "OBEROIRLTY", "GODREJPROP", "PRESTIGE", "LODHA", "PHOENIXLTD",
    "CONCOR", "GMRAIRPORT", "INDUSTOWER", "IDEA", "MCX", "BSE", "CDSL", "ANGELONE",
    "CAMS", "KFINTECH", "MAXHEALTH", "FORTIS", "ALKEM", "TORNTPHARM", "ZYDUSLIFE",
    "LAURUSLABS", "GRANULES", "BIOCON", "SYNGENE", "GLENMARK", "ASTRAL",
    "SUPREMEIND", "KEI", "APLAPOLLO", "JINDALSTEL", "HINDPETRO", "PETRONET",
]


# ============================================================================
# 2. TELEGRAM & MARKET HOURS HELPERS
# ============================================================================
def send_telegram(message: str) -> bool:
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        logger.warning("Telegram credentials missing. Message skipped.")
        return False
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": TELEGRAM_CHAT_ID,
        "text": message,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    try:
        resp = requests.post(url, json=payload, timeout=15)
        if resp.status_code == 200:
            return True
        logger.error("Telegram API error %s: %s", resp.status_code, resp.text)
    except Exception as e:
        logger.error("Telegram send exception: %s", e)
    return False


def is_nse_market_open() -> bool:
    if FORCE_SCAN:
        return True
    now = datetime.now(IST)
    if now.weekday() >= 5:  # Saturday=5, Sunday=6
        return False
    start = now.replace(hour=9, minute=15, second=0, microsecond=0)
    end   = now.replace(hour=15, minute=32, second=0, microsecond=0)
    return start <= now <= end


# ============================================================================
# 3. FETCH OFFICIAL NSE F&O STOCK LIST (DAILY CACHED)
# ============================================================================
def _fetch_nse_csv_text(timeout_sec: float = 12.0) -> str | None:
    """Hard wall-clock bounded fetch so DNS/tarpit hangs can never freeze the scanner."""
    result = {"text": None, "error": None}
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/124.0.0.0 Safari/537.36",
        "Accept": "*/*",
        "Referer": "https://www.nseindia.com/",
        "Connection": "close",
    }

    def _worker():
        try:
            url = "https://nsearchives.nseindia.com/content/fo/fo_mktlots.csv"
            deadline = time.monotonic() + timeout_sec
            with requests.get(url, headers=headers, timeout=(4, 8), stream=True) as resp:
                if resp.status_code != 200:
                    result["error"] = f"HTTP {resp.status_code}"
                    return
                chunks = []
                for chunk in resp.iter_content(chunk_size=16384):
                    if time.monotonic() > deadline:
                        result["error"] = "CSV read deadline exceeded"
                        return
                    if chunk:
                        chunks.append(chunk)
                result["text"] = b"".join(chunks).decode("utf-8", errors="replace")
        except Exception as e:
            result["error"] = str(e)

    t = threading.Thread(target=_worker, daemon=True)
    t.start()
    t.join(timeout=timeout_sec)
    if t.is_alive():
        logger.warning("NSE F&O CSV fetch timed out after %.0fs; using fallback list.", timeout_sec)
        return None
    if result["error"]:
        logger.warning("NSE F&O CSV fetch failed (%s); using fallback list.", result["error"])
        return None
    return result["text"]


def get_nse_fno_symbols() -> list[str]:
    global cached_fno_symbols, cached_fno_date
    today = datetime.now(IST).date()
    if cached_fno_symbols and cached_fno_date == today:
        return cached_fno_symbols

    set_stage("fetching_nse_symbols")
    symbols = set()
    index_exclude = {
        "NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY",
        "NIFTYNXT50", "NIFTYFPI", "SYMBOL",
    }

    csv_text = _fetch_nse_csv_text(timeout_sec=12.0)
    if csv_text:
        try:
            df_lots = pd.read_csv(io.StringIO(csv_text))
            for col in df_lots.columns:
                if "SYMBOL" in col.upper():
                    for val in df_lots[col].dropna().astype(str):
                        sym = val.strip().upper()
                        if (
                            sym
                            and sym not in index_exclude
                            and not sym.startswith("NIFTY")
                            and sym.replace("&", "").replace("-", "").isalnum()
                        ):
                            symbols.add(sym)
                    break
        except Exception as e:
            logger.warning("NSE F&O CSV parse failed (%s); using fallback list.", e)

    if len(symbols) < 50:
        symbols = set(FALLBACK_FNO_SYMBOLS)
        bot_status["nse_source"] = "fallback"
    else:
        bot_status["nse_source"] = "nse_csv"

    cached_fno_symbols = sorted(symbols)
    cached_fno_date = today
    bot_status["fno_symbols_count"] = len(cached_fno_symbols)
    logger.info("Loaded %d NSE F&O symbols (source=%s).", len(cached_fno_symbols), bot_status["nse_source"])
    return cached_fno_symbols


# ============================================================================
# 4. SWASTIKA SIGNAL V1 (EXACT PINE SCRIPT PORT)
# ============================================================================
def calc_wilder_rma(values: np.ndarray, length: int) -> np.ndarray:
    n = len(values)
    rma = np.full(n, np.nan, dtype=float)
    if n < length:
        return rma
    rma[length - 1] = np.mean(values[:length])
    alpha = 1.0 / length
    for i in range(length, n):
        rma[i] = alpha * values[i] + (1.0 - alpha) * rma[i - 1]
    return rma


def calc_swastika_main(df: pd.DataFrame):
    if df is None or len(df) < max(MAIN_ATR_LEN, MAIN_MA_LEN) + 5:
        return None, None, None

    high  = df["High"].to_numpy(dtype=float)
    low   = df["Low"].to_numpy(dtype=float)
    close = df["Close"].to_numpy(dtype=float)
    n     = len(close)

    tr = np.empty(n, dtype=float)
    tr[0] = high[0] - low[0]
    for i in range(1, n):
        tr[i] = max(
            high[i] - low[i],
            abs(high[i] - close[i - 1]),
            abs(low[i] - close[i - 1]),
        )

    atr = calc_wilder_rma(tr, MAIN_ATR_LEN)
    sma = pd.Series(close).rolling(MAIN_MA_LEN).mean().to_numpy(dtype=float)

    up_line = np.full(n, np.nan, dtype=float)
    dn_line = np.full(n, np.nan, dtype=float)
    dirs    = np.ones(n, dtype=int)

    for i in range(n):
        if np.isnan(atr[i]):
            continue
        up_raw = close[i] - MAIN_MULT * atr[i]
        dn_raw = close[i] + MAIN_MULT * atr[i]

        if i == 0 or np.isnan(up_line[i - 1]):
            up_line[i] = up_raw
            dn_line[i] = dn_raw
            dirs[i]    = 1
        else:
            prev_up  = up_line[i - 1]
            prev_dn  = dn_line[i - 1]
            prev_dir = dirs[i - 1]

            up_line[i] = max(up_raw, prev_up) if prev_dir == 1 else up_raw
            dn_line[i] = min(dn_raw, prev_dn) if prev_dir == -1 else dn_raw

            if prev_dir == -1 and close[i] > prev_dn:
                dirs[i] = 1
            elif prev_dir == 1 and close[i] < prev_up:
                dirs[i] = -1
            else:
                dirs[i] = prev_dir

    latest_dir = int(dirs[-1])
    prev_dir   = int(dirs[-2]) if n >= 2 else latest_dir
    st_line    = up_line[-1] if latest_dir == 1 else dn_line[-1]
    main_line  = float(st_line * MAIN_ST_WEIGHT + sma[-1] * (1.0 - MAIN_ST_WEIGHT)) if not np.isnan(sma[-1]) else float(st_line)
    return latest_dir, prev_dir, main_line


# ============================================================================
# 5. TIMEFRAME BUILDERS & FVG TOUCH (COLOR CHANGE) ENGINE
# ============================================================================
def normalize_ist_index(df: pd.DataFrame, is_daily: bool = False) -> pd.DataFrame:
    df = df.dropna(subset=["Open", "High", "Low", "Close"]).copy()
    if df.empty:
        return df
    idx = pd.to_datetime(df.index)
    if idx.tz is None:
        idx = idx.tz_localize(IST)
    else:
        idx = idx.tz_convert(IST)
    if is_daily:
        idx = idx.normalize() + pd.Timedelta(hours=15, minutes=30)
    df.index = idx
    return df[~df.index.duplicated(keep="last")].sort_index()


def build_nse_4h_from_1h(df_1h: pd.DataFrame) -> pd.DataFrame:
    if df_1h.empty:
        return pd.DataFrame()
    temp = df_1h.copy()
    block_close = [
        ts.normalize() + pd.Timedelta(hours=13, minutes=15)
        if ts.hour < 13
        else ts.normalize() + pd.Timedelta(hours=15, minutes=30)
        for ts in temp.index
    ]
    temp["block_close"] = block_close
    df_4h = temp.groupby("block_close").agg(
        Open=("Open", "first"),
        High=("High", "max"),
        Low=("Low", "min"),
        Close=("Close", "last"),
    )
    return df_4h.sort_index()


def build_weekly_from_daily(df_d: pd.DataFrame) -> pd.DataFrame:
    if df_d.empty:
        return pd.DataFrame()
    df_w = df_d.resample("W-FRI").agg(
        Open=("Open", "first"),
        High=("High", "max"),
        Low=("Low", "min"),
        Close=("Close", "last"),
    ).dropna()
    df_w.index = df_w.index.normalize() + pd.Timedelta(hours=15, minutes=30)
    return df_w


def find_newly_touched_bullish_fvgs(
    tf_label: str,
    df_htf: pd.DataFrame,
    df_d: pd.DataFrame,
    df_1h: pd.DataFrame,
) -> list[dict]:
    if df_htf is None or len(df_htf) < 4 or df_1h is None or len(df_1h) < 2:
        return []

    now_ist = datetime.now(IST)
    cutoff_time = now_ist - timedelta(days=MAX_FVG_LOOKBACK_DAYS)

    df_confirmed = df_htf[df_htf.index <= now_ist]
    if len(df_confirmed) < 3:
        return []

    htf_highs = df_confirmed["High"].to_numpy(dtype=float)
    htf_lows  = df_confirmed["Low"].to_numpy(dtype=float)
    htf_times = df_confirmed.index

    curr_1h_time  = df_1h.index[-1]
    curr_1h_low   = float(df_1h["Low"].iloc[-1])
    curr_1h_close = float(df_1h["Close"].iloc[-1])

    hist_1h = df_1h.iloc[:-1]
    first_1h_time = hist_1h.index[0] if not hist_1h.empty else curr_1h_time

    newly_touched = []

    for i in range(2, len(df_confirmed)):
        confirm_ts = htf_times[i]
        if confirm_ts < cutoff_time or confirm_ts >= curr_1h_time:
            continue

        fvg_top    = float(htf_lows[i])
        fvg_bottom = float(htf_highs[i - 2])
        if fvg_top <= fvg_bottom:
            continue

        broken = False
        already_tested = False

        if df_d is not None and not df_d.empty and confirm_ts < first_1h_time:
            pre_d = df_d[(df_d.index > confirm_ts) & (df_d.index < first_1h_time)]
            if not pre_d.empty:
                min_d_low = float(pre_d["Low"].min())
                if min_d_low < fvg_bottom:
                    broken = True
                elif min_d_low < fvg_top:
                    already_tested = True

        if broken or already_tested:
            continue

        if not hist_1h.empty:
            post_1h = hist_1h[hist_1h.index >= confirm_ts]
            if not post_1h.empty:
                min_1h_low = float(post_1h["Low"].min())
                if min_1h_low < fvg_bottom:
                    broken = True
                elif min_1h_low < fvg_top:
                    already_tested = True

        if broken or already_tested:
            continue

        if curr_1h_low < fvg_top and curr_1h_low >= fvg_bottom:
            newly_touched.append({
                "tf": tf_label,
                "fvg_id": f"{tf_label}_{confirm_ts.strftime('%Y%m%d_%H%M')}",
                "created_at": confirm_ts.strftime("%d-%b %H:%M"),
                "top": round(fvg_top, 2),
                "bottom": round(fvg_bottom, 2),
                "curr_low": round(curr_1h_low, 2),
                "ltp": round(curr_1h_close, 2),
            })

    return newly_touched


# ============================================================================
# 6. DAILY CACHE & BATCH SCANNER LOOP
# ============================================================================
def extract_ticker_df(raw_data: pd.DataFrame, ticker: str, batch_len: int) -> pd.DataFrame:
    if raw_data is None or raw_data.empty:
        return pd.DataFrame()
    if batch_len == 1 and not isinstance(raw_data.columns, pd.MultiIndex):
        return raw_data
    if isinstance(raw_data.columns, pd.MultiIndex):
        lvl0 = raw_data.columns.get_level_values(0)
        lvl1 = raw_data.columns.get_level_values(1)
        if ticker in lvl0:
            return raw_data[ticker]
        if ticker in lvl1:
            return raw_data.xs(ticker, axis=1, level=1)
    return pd.DataFrame()


def safe_yf_download(wall_timeout_sec: float = 45.0, **kwargs):
    """Run yf.download with a hard wall-clock timeout so network/TLS hangs cannot freeze the scanner."""
    result = {"df": None, "error": None}
    kwargs.setdefault("timeout", 20)

    def _worker():
        try:
            result["df"] = yf.download(**kwargs)
        except Exception as e:
            result["error"] = e

    t = threading.Thread(target=_worker, daemon=True)
    t.start()
    t.join(timeout=wall_timeout_sec)
    if t.is_alive():
        raise TimeoutError(f"yf.download timed out after {wall_timeout_sec:.0f}s")
    if result["error"] is not None:
        raise result["error"]
    return result["df"]


def ensure_daily_cache(tickers: list[str]):
    """Download 1y Daily data only ONCE per day (saves 50% Yahoo requests & RAM)."""
    global cached_daily_dfs, cached_daily_date
    today = datetime.now(IST).date()
    if cached_daily_date == today and len(cached_daily_dfs) >= len(tickers) * 0.7:
        return

    logger.info("Refreshing daily (1D) cache for %d symbols...", len(tickers))
    if cached_daily_date != today:
        cached_daily_dfs = {}

    empty_streak = 0
    for idx in range(0, len(tickers), BATCH_SIZE):
        batch = [t for t in tickers[idx : idx + BATCH_SIZE] if t not in cached_daily_dfs]
        if not batch:
            continue
        set_stage(f"refreshing_daily_cache {idx}/{len(tickers)}")
        try:
            raw_1d = safe_yf_download(
                wall_timeout_sec=45.0,
                tickers=batch,
                period="1y",
                interval="1d",
                group_by="ticker",
                auto_adjust=False,
                progress=False,
                threads=YF_THREADS,
            )
            if raw_1d is None or raw_1d.empty:
                empty_streak += 1
                logger.warning("Empty 1D batch response (possible rate-limit).")
                if empty_streak >= 2:
                    logger.warning("Stopping 1D cache refresh early to avoid rate-limit.")
                    break
                time.sleep(10)
                continue

            empty_streak = 0
            for ticker in batch:
                df_d = normalize_ist_index(
                    extract_ticker_df(raw_1d, ticker, len(batch)),
                    is_daily=True,
                )
                if not df_d.empty:
                    cached_daily_dfs[ticker] = df_d
            bot_status["daily_cache_count"] = len(cached_daily_dfs)
            del raw_1d
        except TimeoutError as e:
            logger.error("yfinance 1D batch timeout: %s", e)
            bot_status["last_error"] = str(e)
            break
        except Exception as e:
            logger.error("yfinance 1D batch download error: %s", e)
            bot_status["last_error"] = str(e)
            time.sleep(5)

        time.sleep(BATCH_DELAY_SEC)

    if len(cached_daily_dfs) > 0:
        cached_daily_date = today
    bot_status["daily_cache_count"] = len(cached_daily_dfs)
    logger.info("Daily cache ready: %d/%d symbols.", len(cached_daily_dfs), len(tickers))


def get_daily_df_for_ticker(ticker: str) -> pd.DataFrame:
    df_d = cached_daily_dfs.get(ticker)
    if df_d is not None and not df_d.empty:
        return df_d
    # Lazy fallback: જો cache માં miss થયું હોય અને 1H BUY હોય તો જ fetch કરો
    try:
        raw_1d = safe_yf_download(
            wall_timeout_sec=25.0,
            tickers=ticker,
            period="1y",
            interval="1d",
            auto_adjust=False,
            progress=False,
            threads=1,
        )
        df_d = normalize_ist_index(extract_ticker_df(raw_1d, ticker, 1), is_daily=True)
        if not df_d.empty:
            cached_daily_dfs[ticker] = df_d
            bot_status["daily_cache_count"] = len(cached_daily_dfs)
        return df_d
    except Exception as e:
        logger.debug("Lazy 1D fetch failed for %s: %s", ticker, e)
        return pd.DataFrame()


def run_scan_cycle():
    global last_alert_reset_date
    now_ist = datetime.now(IST)

    if last_alert_reset_date != now_ist.date():
        bot_status["alerts_sent_today"] = 0
        bot_status["recent_alerts"] = []
        last_alert_reset_date = now_ist.date()

    if not is_nse_market_open():
        set_stage("market_closed")
        return

    t_start = time.time()
    bot_status["last_scan_start"] = now_ist.strftime("%Y-%m-%d %H:%M:%S IST")
    bot_status["last_error"] = None
    bot_status["last_1h_ok_batches"] = 0
    bot_status["last_1h_empty_batches"] = 0
    set_stage("starting_scan")

    symbols = get_nse_fno_symbols()
    tickers = [f"{s}.NS" for s in symbols]

    # 1D data દિવસમાં એક જ વાર cache કરો
    ensure_daily_cache(tickers)

    empty_streak = 0
    for idx in range(0, len(tickers), BATCH_SIZE):
        batch = tickers[idx : idx + BATCH_SIZE]
        set_stage(f"scanning_1h {idx}/{len(tickers)}")
        try:
            raw_1h = safe_yf_download(
                wall_timeout_sec=45.0,
                tickers=batch,
                period="90d",
                interval="1h",
                group_by="ticker",
                auto_adjust=False,
                progress=False,
                threads=YF_THREADS,
            )
            if raw_1h is None or raw_1h.empty:
                empty_streak += 1
                bot_status["last_1h_empty_batches"] += 1
                msg = f"Empty 1H batch response ({empty_streak}) - possible Yahoo rate-limit"
                logger.warning(msg)
                bot_status["last_error"] = msg
                if empty_streak >= 2:
                    logger.warning("Aborting current scan cycle to let Yahoo rate-limit cool down.")
                    break
                time.sleep(15)
                continue
            empty_streak = 0
            bot_status["last_1h_ok_batches"] += 1
        except TimeoutError as e:
            logger.error("yfinance 1H batch timeout: %s", e)
            bot_status["last_error"] = str(e)
            break
        except Exception as e:
            logger.error("yfinance 1H batch download error: %s", e)
            bot_status["last_error"] = str(e)
            time.sleep(10)
            continue

        for ticker in batch:
            symbol = ticker.replace(".NS", "")
            try:
                df_1h = normalize_ist_index(extract_ticker_df(raw_1h, ticker, len(batch)), is_daily=False)
                if len(df_1h) < 110:
                    continue

                # 1. Check 1H Swastika BUY Signal
                sw_dir, sw_prev_dir, sw_line = calc_swastika_main(df_1h)
                if sw_dir != 1:
                    continue

                df_d  = get_daily_df_for_ticker(ticker)
                df_4h = build_nse_4h_from_1h(df_1h)
                df_w  = build_weekly_from_daily(df_d)

                tf_map = {
                    "4H": df_4h,
                    "D":  df_d,
                    "W":  df_w,
                }

                # 2. Check 4H / D / W Untested Bullish FVG Touch (Color Change)
                hits = []
                for tf_name in ACTIVE_FVG_TFS:
                    touched_list = find_newly_touched_bullish_fvgs(tf_name, tf_map[tf_name], df_d, df_1h)
                    for hit in touched_list:
                        alert_key = (symbol, hit["fvg_id"])
                        if alert_key not in alerted_fvgs:
                            alerted_fvgs.add(alert_key)
                            hits.append(hit)

                if hits:
                    signal_tag = "FRESH BUY 🔥" if sw_prev_dir == -1 else "ACTIVE BUY ✅"
                    tf_summary = ", ".join(sorted({h["tf"] for h in hits}))
                    zone_lines = "\n".join(
                        f"• <b>{h['tf']} Bullish FVG</b> ({h['created_at']}): <code>{h['bottom']} - {h['top']}</code>"
                        for h in hits
                    )
                    ltp = hits[0]["ltp"]
                    curr_low = hits[0]["curr_low"]

                    msg = (
                        f"🟢 <b>SWASTIKA 1H BUY + FVG TOUCH</b>\n"
                        f"━━━━━━━━━━━━━━━━━━━━\n"
                        f"📌 <b>Stock:</b> <code>{symbol}</code> (NSE F&O)\n"
                        f"📈 <b>1H Swastika:</b> {signal_tag}\n"
                        f"💠 <b>Sky Blue Line:</b> <code>{round(sw_line, 2)}</code>\n"
                        f"🎯 <b>FVG Touched (Color Changed):</b> <b>{tf_summary}</b>\n"
                        f"{zone_lines}\n"
                        f"💵 <b>LTP:</b> <code>{ltp}</code> | <b>1H Low:</b> <code>{curr_low}</code>\n"
                        f"🕒 <b>Time:</b> {datetime.now(IST).strftime('%d-%b %I:%M %p IST')}"
                    )

                    if send_telegram(msg):
                        bot_status["alerts_sent_today"] += 1
                        bot_status["recent_alerts"].insert(0, {
                            "time": datetime.now(IST).strftime("%H:%M:%S"),
                            "symbol": symbol,
                            "tfs": tf_summary,
                            "ltp": ltp,
                        })
                        bot_status["recent_alerts"] = bot_status["recent_alerts"][:25]
                        logger.info("Alert sent -> %s (%s)", symbol, tf_summary)

            except Exception as e:
                logger.debug("Error processing %s: %s", symbol, e)

        del raw_1h
        time.sleep(BATCH_DELAY_SEC)

    bot_status["last_scan_end"] = datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S IST")
    bot_status["last_scan_duration_sec"] = round(time.time() - t_start, 1)
    set_stage("scan_complete")


def scanner_worker():
    bot_status["running"] = True
    set_stage("thread_started")
    logger.info("Swastika + FVG Scanner thread started (yfinance=%s, curl_cffi=%s).", bot_status["yfinance_version"], HAS_CURL_CFFI)
    while True:
        try:
            run_scan_cycle()
        except Exception as e:
            logger.exception("Unhandled error in scanner loop: %s", e)
            bot_status["last_error"] = str(e)
        if bot_status["stage"] != "market_closed":
            set_stage("sleeping")
        time.sleep(SCAN_INTERVAL_SEC)


_lock_file = None

def start_scanner_once():
    global _lock_file
    try:
        _lock_file = open("/tmp/swastika_fvg_scanner.lock", "w")
        fcntl.flock(_lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        t = threading.Thread(target=scanner_worker, daemon=True)
        t.start()
    except BlockingIOError:
        logger.info("Scanner already running in another worker; skipping duplicate start.")


# ============================================================================
# 7. FLASK ROUTES (Render & cron-job.org Keep-Alive)
# ============================================================================
@app.route("/")
def health():
    return "OK - NSE F&O 1H Swastika BUY + 4H/D/W FVG Bot Running", 200


@app.route("/status")
def status():
    return jsonify(bot_status), 200


@app.route("/test")
def test_alert():
    ok = send_telegram(
        f"✅ <b>Test Alert</b>\nNSE F&O 1H Swastika BUY + 4H/D/W FVG Bot લાઇવ છે.\n"
        f"🕒 {datetime.now(IST).strftime('%d-%b-%Y %I:%M %p IST')}"
    )
    return jsonify({"telegram_sent": ok}), 200 if ok else 500


start_scanner_once()

if __name__ == "__main__":
    port = int(os.getenv("PORT", "10000"))
    app.run(host="0.0.0.0", port=port)
