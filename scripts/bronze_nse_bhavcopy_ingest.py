# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# ============================================================
# NOTEBOOK  : bronze_nse_bhavcopy_ingest
# LAYER     : Bronze (raw ingestion)
# PURPOSE   : Download NSE Equity Bhavcopy (OHLCV + Delivery %)
#             and store in Delta Lake — idempotent, incremental
# SCHEDULE  : Daily at 16:30 IST (Mon–Fri) via Databricks Job
# AUTHOR    : Chandu | GPI Swing Trading System
# VERSION   : 1.0
# ============================================================

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze Layer — NSE Bhavcopy
# MAGIC **File used**: `sec_bhavdata_full_DDMMYYYY.csv` from NSE archives
# MAGIC - Contains: Symbol, OHLC, Volume, **Delivery Qty, Delivery %**
# MAGIC - Available: ~5–6 PM IST every trading day
# MAGIC - Source: `https://nsearchives.nseindia.com/products/content/`

# COMMAND ----------

# ── CELL 1: IMPORTS ──────────────────────────────────────────────────────────

import requests
import pandas as pd
import io
import time
import random
import uuid
import logging
from datetime import datetime, date, timedelta
from typing import Optional, Tuple, Set
import  numpy  as np

from pyspark.sql import functions as F, Row
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    LongType, DateType, TimestampType, BooleanType
)
from delta.tables import DeltaTable

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("bronze.bhavcopy")

print("✅ Imports loaded")

# COMMAND ----------

# ── CELL 2: CONFIGURATION ────────────────────────────────────────────────────
# Update BASE_PATH to your ADLS Gen2 or DBFS location

# ── Storage paths ─────────────────────────────────────────────────────────────
BASE_PATH = "dbfs:/user/chandu/swing_trading"
BRONZE_PATH           = f"{BASE_PATH}/bronze"
BHAVCOPY_TABLE_PATH   = f"{BRONZE_PATH}/nse_bhavcopy"
BULK_DEALS_TABLE_PATH = f"{BRONZE_PATH}/nse_bulk_deals"     # future use
AUDIT_TABLE_PATH      = f"{BRONZE_PATH}/load_audit"

# ── Table names (Hive metastore) ──────────────────────────────────────────────
DB_BRONZE             = "bronze_swing"                      # ← change if needed
BHAVCOPY_TABLE        = f"{DB_BRONZE}.nse_bhavcopy"
AUDIT_TABLE           = f"{DB_BRONZE}.load_audit"

# ── NSE source URLs ───────────────────────────────────────────────────────────
# Primary: sec_bhavdata_full has OHLCV + Delivery in one file
NSE_BHAVCOPY_PRIMARY  = (
    "https://nsearchives.nseindia.com/products/content/"
    "sec_bhavdata_full_{ddmmyyyy}.csv"
)
# Fallback: older archive path (try if primary gives 404)
NSE_BHAVCOPY_FALLBACK = (
    "https://archives.nseindia.com/products/content/"
    "sec_bhavdata_full_{ddmmyyyy}.csv"
)
NSE_HOME_URL          = "https://www.nseindia.com"

# ── Series to include ─────────────────────────────────────────────────────────
# EQ  = Normal equity (most stocks)
# BE  = Trade-to-trade equity (also delivery-based)
# BZ  = Trade-to-trade Z group
VALID_SERIES          = {"EQ", "BE", "BZ"}

# ── Download settings ─────────────────────────────────────────────────────────
MAX_RETRIES           = 3
RETRY_BASE_DELAY      = 5          # seconds, multiplied by attempt number
REQUEST_TIMEOUT       = 45         # seconds
MIN_EXPECTED_EQ_ROWS  = 200        # sanity check — Nifty 500 alone = 500 rows

# ── Historical backfill ───────────────────────────────────────────────────────
HISTORICAL_CALENDAR_DAYS =  300    # ~60 trading days

print("✅ Configuration loaded")
print(f"   Bronze path : {BRONZE_PATH}")
print(f"   DB          : {DB_BRONZE}")

# COMMAND ----------


# COMMAND ----------
# ── CELL 3: DELTA LAKE SCHEMA SETUP ─────────────────────────────────────────
# Run ONCE on first setup. Safe to re-run (CREATE IF NOT EXISTS).

def setup_schemas():
    """Create database and Delta tables with full schema."""

    # Database
    spark.sql(f"""
        CREATE DATABASE IF NOT EXISTS {DB_BRONZE}
        COMMENT 'Bronze layer — raw NSE market data for swing trading system'
    """)
    print(f"✅ Database: {DB_BRONZE}")

    # ── Main bhavcopy table ───────────────────────────────────────────────────
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {BHAVCOPY_TABLE} (

            -- ── Identifiers ──────────────────────────────────────────────────
            trade_date          DATE        NOT NULL
                                            COMMENT 'NSE trading date (partition key)',
            symbol              STRING      NOT NULL
                                            COMMENT 'NSE ticker symbol e.g. RELIANCE',
            series              STRING      NOT NULL
                                            COMMENT 'Market series: EQ / BE / BZ',

            -- ── Price fields ─────────────────────────────────────────────────
            open_price          DOUBLE      COMMENT 'Opening price (INR)',
            high_price          DOUBLE      COMMENT 'Day high (INR)',
            low_price           DOUBLE      COMMENT 'Day low (INR)',
            close_price         DOUBLE      NOT NULL
                                            COMMENT 'Closing price (INR)',
            last_price          DOUBLE      COMMENT 'Last traded price (INR)',
            prev_close          DOUBLE      COMMENT 'Previous close (INR)',

            -- ── Volume fields ────────────────────────────────────────────────
            total_traded_qty    LONG        COMMENT 'Total shares traded (volume)',
            turnover_lacs       DOUBLE      COMMENT 'Turnover in lakhs (INR)',
            no_of_trades        LONG        COMMENT 'Number of trades executed',

            -- ── Delivery fields (KEY — institutional footprint signal) ───────
            deliv_qty           LONG        COMMENT 'Shares taken for delivery',
            deliv_per           DOUBLE      COMMENT 'Delivery % = deliv_qty/total * 100',

            -- ── Derived fields (calculated at ingest) ────────────────────────
            price_change_pct    DOUBLE      COMMENT '% change vs prev_close',
            day_range_pct       DOUBLE      COMMENT '(high-low)/close * 100',
            is_bullish          BOOLEAN     COMMENT 'True if close > open',

            -- ── Audit fields ──────────────────────────────────────────────────
            _source_file        STRING      COMMENT 'NSE CSV filename downloaded',
            _load_ts            TIMESTAMP   COMMENT 'UTC timestamp of load',
            _batch_id           STRING      COMMENT 'Run ID for lineage tracking'
        )
        USING DELTA
        PARTITIONED BY (trade_date)
        COMMENT 'NSE daily equity bhavcopy with delivery data — Bronze'
        TBLPROPERTIES (
            'delta.autoOptimize.optimizeWrite' = 'true',
            'delta.autoOptimize.autoCompact'   = 'true',
            'delta.enableChangeDataFeed'        = 'true',
            'delta.dataSkippingNumIndexedCols'  = '4',
            'delta.columnMapping.mode'          = 'name'
        )
    """)
    print(f"✅ Table: {BHAVCOPY_TABLE}")

    # ── Audit / load tracking table ───────────────────────────────────────────
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {AUDIT_TABLE} (
            trade_date          DATE        NOT NULL
                                            COMMENT 'Trading date attempted',
            load_ts             TIMESTAMP   NOT NULL
                                            COMMENT 'UTC timestamp of this attempt',
            status              STRING      NOT NULL
                                            COMMENT 'SUCCESS/FAILED/HOLIDAY/WEEKEND/SKIP',
            source_url          STRING      COMMENT 'URL that was requested',
            rows_raw            LONG        COMMENT 'Rows in raw CSV before any filter',
            rows_series_filter  LONG        COMMENT 'Rows after EQ/BE/BZ filter',
            rows_loaded         LONG        COMMENT 'Rows written to Delta',
            download_secs       DOUBLE      COMMENT 'Download time in seconds',
            error_msg           STRING      COMMENT 'Error detail if FAILED',
            batch_id            STRING      COMMENT 'Batch run UUID'
        )
        USING DELTA
        COMMENT 'Load audit trail — every bhavcopy ingestion attempt logged here'
        TBLPROPERTIES (
            'delta.autoOptimize.optimizeWrite' = 'true'
        )
    """)
    print(f"✅ Table: {AUDIT_TABLE}")
    print("\n✅ Schema setup complete. Safe to re-run.")

# Uncomment to run schema setup:
setup_schemas()


# COMMAND ----------

# ── CELL 4: NSE TRADING HOLIDAY CALENDAR ─────────────────────────────────────
# Update with official NSE holiday list each year.
# Source: https://www.nseindia.com/trade/market-timings-holidays

NSE_HOLIDAYS: dict[date, str] = {
    # ── 2025 ──────────────────────────────────────────────────────────────────
    date(2025, 1, 26):  "Republic Day",
    date(2025, 2, 26):  "Mahashivratri",
    date(2025, 3, 14):  "Holi",
    date(2025, 4, 10):  "Shree Ram Navami",
    date(2025, 4, 14):  "Dr. Ambedkar Jayanti",
    date(2025, 4, 18):  "Good Friday",
    date(2025, 5, 1):   "Maharashtra Day",
    date(2025, 8, 15):  "Independence Day",
    date(2025, 8, 27):  "Ganesh Chaturthi",
    date(2025, 10, 2):  "Gandhi Jayanti / Dussehra",
    date(2025, 10, 20): "Diwali Laxmi Puja",
    date(2025, 10, 21): "Diwali Balipratipada",
    date(2025, 11, 5):  "Guru Nanak Jayanti",
    date(2025, 12, 25): "Christmas",

    # ── 2026 — UPDATE when NSE publishes official list ────────────────────────
    date(2026, 1, 26):  "Republic Day",
    date(2026, 3, 3):   "Holi",
    date(2026, 3, 30):  "Gudi Padwa",
    date(2026, 4, 3):   "Good Friday",
    date(2026, 4, 14):  "Dr. Ambedkar Jayanti",
    date(2026, 4, 29):  "Buddha Purnima",
    date(2026, 5, 1):   "Maharashtra Day",
    date(2026, 6, 17):  "Bakri Id",
    date(2026, 8, 15):  "Independence Day",
    date(2026, 8, 27):  "Ganesh Chaturthi",
    date(2026, 10, 2):  "Gandhi Jayanti",
    date(2026, 10, 20): "Dussehra",
    date(2026, 11, 3):  "Diwali Laxmi Puja",
    date(2026, 11, 4):  "Diwali Balipratipada",
    date(2026, 11, 23): "Guru Nanak Jayanti",
    date(2026, 12, 25): "Christmas",
}


def is_trading_day(d: date) -> bool:
    """True if the given date is an NSE trading day (not weekend or holiday)."""
    return d.weekday() < 5 and d not in NSE_HOLIDAYS


def get_trading_days(start: date, end: date) -> list[date]:
    """Return sorted list of all NSE trading days between start and end (inclusive)."""
    result = []
    current = start
    while current <= end:
        if is_trading_day(current):
            result.append(current)
        current += timedelta(days=1)
    return result


# Quick validation
sample = get_trading_days(date(2026, 8, 17), date(2026, 8, 23))
print(f"Trading days Aug 17–23 2026: {[d.strftime('%a %d-%b') for d in sample]}")

# COMMAND ----------

# ── CELL 5: NSE BHAVCOPY DOWNLOADER ──────────────────────────────────────────
# Handles: session management, retry with backoff, 403/404, fallback URL

NSE_REQUEST_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept":          "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Accept-Encoding": "gzip, deflate, br",
    "Referer":         "https://www.nseindia.com/",
    "Connection":      "keep-alive",
    "Cache-Control":   "no-cache, no-store",
    "Pragma":          "no-cache",
}


def get_nse_session() -> requests.Session:
    """
    Create a requests Session with NSE cookies.

    NSE uses Cloudflare and requires:
    1. Proper User-Agent (browser-like)
    2. A prior visit to nseindia.com to get session cookies
    3. Referer header on the actual data URL

    This simulates a browser visit before downloading.
    """
    session = requests.Session()
    session.headers.update(NSE_REQUEST_HEADERS)

    try:
        resp = session.get(NSE_HOME_URL, timeout=REQUEST_TIMEOUT)
        resp.raise_for_status()
        logger.info(f"NSE session established. Cookies: {list(session.cookies.keys())}")
        time.sleep(random.uniform(1.5, 3.0))   # Polite delay after home visit
    except Exception as e:
        # Non-fatal — direct download may still work
        logger.warning(f"Could not prime NSE session: {e}")

    return session


def build_urls(trade_date: date) -> list[tuple[str, str]]:
    """Return [(label, url)] list — primary first, fallback second."""
    ddmmyyyy = trade_date.strftime("%d%m%Y")
    return [
        ("primary",  NSE_BHAVCOPY_PRIMARY.format(ddmmyyyy=ddmmyyyy)),
        ("fallback", NSE_BHAVCOPY_FALLBACK.format(ddmmyyyy=ddmmyyyy)),
    ]


def download_csv(session: requests.Session, url: str) -> Tuple[str, float]:
    """
    Download one URL. Returns (csv_text, elapsed_seconds).
    Raises on any error — caller handles retries.
    """
    t0 = time.time()
    resp = session.get(url, timeout=REQUEST_TIMEOUT)

    if resp.status_code == 404:
        raise FileNotFoundError(f"404 Not Found: {url}")
    if resp.status_code == 403:
        raise PermissionError(f"403 Forbidden: {url} — NSE may require fresh session")

    resp.raise_for_status()
    content = resp.text
    elapsed = time.time() - t0

    # Guard: NSE sometimes returns an HTML error page instead of CSV
    if content.lstrip().startswith("<"):
        raise ValueError(f"Got HTML response (not CSV). NSE may be blocking: {url[:80]}")
    if len(content) < 1000:
        raise ValueError(f"Response suspiciously small ({len(content)} bytes): {url[:80]}")

    return content, elapsed


def download_bhavcopy(
    trade_date: date,
    session: requests.Session
) -> Tuple[pd.DataFrame, str, float]:
    """
    Download and parse NSE bhavcopy for a single trading date.

    Strategy:
      - Try primary URL first, fallback URL second
      - Each URL gets MAX_RETRIES attempts with exponential backoff
      - 404 on primary → try fallback immediately (holiday detection)
      - 403 → refresh session and retry

    Returns:
        (raw_dataframe, source_url_used, download_seconds)

    Raises:
        FileNotFoundError  → date is a holiday or data not published yet
        Exception          → all retries exhausted
    """
    url_options = build_urls(trade_date)

    for label, url in url_options:
        logger.info(f"Trying {label} URL for {trade_date}")
        last_exc = None

        for attempt in range(1, MAX_RETRIES + 1):
            try:
                print(f"   [{label}] attempt {attempt}/{MAX_RETRIES}")
                csv_text, elapsed = download_csv(session, url)

                df = pd.read_csv(io.StringIO(csv_text))
                # NSE sometimes has leading/trailing spaces in column names
                df.columns = df.columns.str.strip()
                print(f"   ✅ {len(df)} rows in {elapsed:.1f}s")
                return df, url, elapsed

            except FileNotFoundError:
                # 404 on this URL — try fallback, not retry
                logger.warning(f"404 on {label} URL for {trade_date}")
                last_exc = FileNotFoundError(f"404 for {trade_date}")
                break  # Break retry loop, try next URL

            except PermissionError as e:
                logger.warning(f"403 received — refreshing session")
                session = get_nse_session()
                last_exc = e
                time.sleep(random.uniform(3, 6))

            except Exception as e:
                last_exc = e
                print(f"   ❌ Error: {e}")
                if attempt < MAX_RETRIES:
                    sleep = RETRY_BASE_DELAY * attempt + random.uniform(1, 2)
                    print(f"   Retrying in {sleep:.1f}s...")
                    time.sleep(sleep)

    # Both URLs exhausted
    if isinstance(last_exc, FileNotFoundError):
        raise FileNotFoundError(
            f"Bhavcopy not found for {trade_date}. "
            f"Likely NSE holiday or data not yet published."
        )
    raise Exception(f"All download attempts failed for {trade_date}. Last: {last_exc}")


# COMMAND ----------

# ── CELL 6: DATA VALIDATION & TRANSFORMATION ────────────────────────────────
# Handles ALL known NSE data quirks. Bronze = raw but clean.

# Raw NSE column names (after strip) → our schema names
RAW_TO_SCHEMA = {
    "SYMBOL":        "symbol",
    "SERIES":        "series",
    "OPEN_PRICE":    "open_price",
    "HIGH_PRICE":    "high_price",
    "LOW_PRICE":     "low_price",
    "CLOSE_PRICE":   "close_price",
    "LAST_PRICE":    "last_price",
    "PREV_CLOSE":    "prev_close",
    "TTL_TRD_QNTY": "total_traded_qty",
    "TURNOVER_LACS": "turnover_lacs",
    "NO_OF_TRADES":  "no_of_trades",
    "DELIV_QTY":     "deliv_qty",
    "DELIV_PER":     "deliv_per",
}

# Values NSE uses for "not available" in numeric fields
NSE_NULL_VALUES = {"-", " - ", "NA", "N/A", "", "nan", "NaN", "None"}


def safe_numeric(series: pd.Series) -> pd.Series:
    """
    Convert NSE column to numeric.
    NSE quirks handled:
      '-'   → null (delivery not available, e.g. on ex-date)
      'NA'  → null
      ''    → null
      >100% delivery → clamped (rare NSE data error)
    """
    cleaned = series.astype(str).str.strip()
    cleaned = cleaned.replace(list(NSE_NULL_VALUES), None)
    return pd.to_numeric(cleaned, errors="coerce")


def validate_and_transform(
    raw_df:     pd.DataFrame,
    trade_date: date,
    batch_id:   str,
    source_url: str,
) -> Tuple[pd.DataFrame, int, int]:
    """
    Clean, validate, and enrich raw NSE bhavcopy data.

    Edge cases handled:
      ✅ NSE column name format variations (spaces, case)
      ✅ Missing columns (graceful null fill)
      ✅ DELIV_PER = '-' or blank (not available → null)
      ✅ DELIV_PER slightly >100 (NSE rounding bug → clamp to 100)
      ✅ Invalid prices (zero, negative, high < low)
      ✅ Duplicate SYMBOL+SERIES rows (take last)
      ✅ DELIV_PER back-calculation when NSE value is null
      ✅ Series filter (EQ, BE, BZ only)
      ✅ String whitespace in symbol names

    Returns:
        (clean_dataframe, rows_raw, rows_after_series_filter)
    """
    df = raw_df.copy()
    rows_raw = len(df)
    print(f"   Transforming {rows_raw} raw rows...")

    # ── Step 1: Normalize column names ───────────────────────────────────────
    df.columns = df.columns.str.strip().str.upper()

    # Handle NSE format variations
    # Older files sometimes use 'TOTTRDQTY' instead of 'TTL_TRD_QNTY'
    ALT_NAMES = {
        "TOTTRDQTY":  "TTL_TRD_QNTY",
        "TOTTRDVAL":  "TURNOVER_LACS",
        "TOTALTRADES": "NO_OF_TRADES",
    }
    df.rename(columns=ALT_NAMES, inplace=True)

    # Add any completely missing columns as null (future-proof against format changes)
    for col in RAW_TO_SCHEMA:
        if col not in df.columns:
            logger.warning(f"Column '{col}' missing from NSE file — filling with null")
            df[col] = None

    # ── Step 2: Rename to schema ─────────────────────────────────────────────
    df = df.rename(columns=RAW_TO_SCHEMA)
    df = df[[v for v in RAW_TO_SCHEMA.values()]]

    # ── Step 3: String cleanup ───────────────────────────────────────────────
    df["symbol"] = df["symbol"].astype(str).str.strip().str.upper()
    df["series"] = df["series"].astype(str).str.strip().str.upper()

    # ── Step 4: Series filter ────────────────────────────────────────────────
    df = df[df["series"].isin(VALID_SERIES)].copy()
    rows_series = len(df)
    print(f"   After series filter: {rows_series} rows "
          f"({rows_raw - rows_series} non-EQ/BE/BZ dropped)")

    if rows_series == 0:
        avail = raw_df.iloc[:, 1].unique().tolist()[:10]
        raise ValueError(
            f"Zero rows after series filter. Available series in file: {avail}"
        )

    # ── Step 5: Numeric conversion ───────────────────────────────────────────
    float_cols = ["open_price", "high_price", "low_price", "close_price",
                  "last_price", "prev_close", "turnover_lacs", "deliv_per"]
    int_cols   = ["total_traded_qty", "no_of_trades", "deliv_qty"]

    for col in float_cols:
        df[col] = safe_numeric(df[col])
    for col in int_cols:
        df[col] = pd.to_numeric(
            df[col].astype(str).str.strip().replace(list(NSE_NULL_VALUES), None),
            errors="coerce"
        ).astype("Int64")  # Pandas nullable integer → handles NULL

    # ── Step 6: Price sanity checks ──────────────────────────────────────────
    
# ── Step 6: OHLC price validation ────────────────────────────────────────
# Reject rows with missing, non-positive or logically inconsistent OHLC.

    ohlc_cols = [
        "open_price",
        "high_price",
        "low_price",
        "close_price"
    ]

    # A. Missing OHLC values
    missing_ohlc = df[ohlc_cols].isna().any(axis=1)

    # B. Zero or negative OHLC values
    nonpositive_ohlc = (df[ohlc_cols] <= 0).any(axis=1)

    # C. Invalid candle relationships
    invalid_ohlc_structure = (
        (df["high_price"] < df["low_price"]) |
        (df["high_price"] < df["open_price"]) |
        (df["high_price"] < df["close_price"]) |
        (df["low_price"] > df["open_price"]) |
        (df["low_price"] > df["close_price"])
    )

    # Combine all OHLC validation failures
    bad_price = (
        missing_ohlc |
        nonpositive_ohlc |
        invalid_ohlc_structure
    )

    # Audit counts before dropping rows
    invalid_ohlc_rows = int(bad_price.sum())
    missing_ohlc_rows = int(missing_ohlc.sum())
    nonpositive_ohlc_rows = int(nonpositive_ohlc.sum())
    invalid_structure_rows = int(invalid_ohlc_structure.sum())

    if invalid_ohlc_rows > 0:
        bad_symbols = df.loc[bad_price, "symbol"].tolist()

        logger.warning(
            f"OHLC validation failed: {invalid_ohlc_rows} rows rejected. "
            f"Missing OHLC: {missing_ohlc_rows}, "
            f"Non-positive OHLC: {nonpositive_ohlc_rows}, "
            f"Invalid candle structure: {invalid_structure_rows}. "
            f"Symbols: {bad_symbols[:10]}"
        )

        df = df.loc[~bad_price].copy()

    # Previous close is validated separately.
    # Invalid previous close does NOT cause the OHLC row to be rejected.
    invalid_previous_close = (
        df["prev_close"].isna() |
        (df["prev_close"] <= 0)
    )

    invalid_previous_close_rows = int(invalid_previous_close.sum())

    if invalid_previous_close_rows > 0:
        logger.warning(
            f"{invalid_previous_close_rows} rows have missing or invalid "
            f"previous close. Rows retained; price_change_pct will be NULL."
        )

    

    # ── Step 7: Delivery % validation ────────────────────────────────────────
    # Back-calculate deliv_per where NSE left it null but we have the components
    missing_per = (
        df["deliv_per"].isna() &
        df["deliv_qty"].notna() &
        df["total_traded_qty"].notna() &
        (df["total_traded_qty"] > 0)
    )
    df.loc[missing_per, "deliv_per"] = (
        df.loc[missing_per, "deliv_qty"].astype(float) /
        df.loc[missing_per, "total_traded_qty"].astype(float) * 100
    ).round(2)

    # Clamp 0–100 (NSE occasionally publishes 100.xx due to corporate action day)
    df["deliv_per"] = df["deliv_per"].clip(lower=0, upper=100)

    # ── Step 8: Deduplication ────────────────────────────────────────────────
    # On rare occasions NSE publishes duplicate rows for the same symbol+series
    n_before = len(df)
    df = df.drop_duplicates(subset=["symbol", "series"], keep="last")
    if len(df) < n_before:
        logger.warning(f"Removed {n_before - len(df)} duplicate symbol+series rows")

    
    # ── Step 9: Derived columns ─────────────────────────────────────────────
    df["trade_date"] = trade_date

    # Calculate daily price change only when previous close is valid
    df["price_change_pct"] = np.nan

    valid_prev_close = (
        df["prev_close"].notna() &
        (df["prev_close"] > 0)
    )

    df.loc[valid_prev_close, "price_change_pct"] = (
        (
            df.loc[valid_prev_close, "close_price"] -
            df.loc[valid_prev_close, "prev_close"]
        ) /
        df.loc[valid_prev_close, "prev_close"] * 100
    ).round(4)

    # Daily high-low range
    df["day_range_pct"] = (
        (df["high_price"] - df["low_price"]) /
        df["close_price"] * 100
    ).round(4)

    # Official candle classification — unchanged
    df["is_bullish"] = df["close_price"] > df["open_price"]


    # ── Step 10: Derived columns ──────────────────────────────────────────────
    df["trade_date"] = trade_date

    df["price_change_pct"] = (
        (df["close_price"] - df["prev_close"]) / df["prev_close"] * 100
    ).round(4)

    df["day_range_pct"] = (
        (df["high_price"] - df["low_price"]) / df["close_price"] * 100
    ).round(4)

    df["is_bullish"] = df["close_price"] > df["open_price"]

    # ── Step 10: Audit columns ───────────────────────────────────────────────
    df["_source_file"] = source_url.rsplit("/", 1)[-1]
    df["_load_ts"]     = datetime.utcnow()
    df["_batch_id"]    = batch_id

    # ── Final column order ───────────────────────────────────────────────────
    FINAL_COLS = [
        "trade_date", "symbol", "series",
        "open_price", "high_price", "low_price", "close_price",
        "last_price", "prev_close",
        "total_traded_qty", "turnover_lacs", "no_of_trades",
        "deliv_qty", "deliv_per",
        "price_change_pct", "day_range_pct", "is_bullish",
        "_source_file", "_load_ts", "_batch_id",
    ]
    df = df[[c for c in FINAL_COLS if c in df.columns]]

    print(f"   ✅ Transform complete: {rows_raw} raw → {rows_series} filtered → "
          f"{len(df)} clean rows")
    return df, rows_raw, rows_series


# COMMAND ----------

# ── CELL 7: DELTA LAKE WRITER ────────────────────────────────────────────────
# Idempotent: safe to re-run for same date (replaces, never duplicates)

def write_to_delta(pdf: pd.DataFrame, trade_date: date) -> int:
    """
    Write pandas DataFrame to Bronze Delta table.

    Design: DELETE partition → INSERT (not MERGE on every row).
    This is faster than row-level MERGE for our scale (~2000 rows/day)
    and cleanly handles re-runs where NSE published corrected data.

    Returns: rows written
    """
    sdf = spark.createDataFrame(pdf)
    sdf = sdf.withColumn("trade_date", F.to_date(F.col("trade_date").cast("string")))
    rows = sdf.count()

    # First-ever write — table already registered in Unity Catalog
    if not spark.catalog.tableExists(BHAVCOPY_TABLE):
        (sdf.write
             .format("delta")
             .mode("overwrite")
             .partitionBy("trade_date")
             .option("overwriteSchema", "true")
             .saveAsTable(BHAVCOPY_TABLE))
        print(f"   ✅ Delta table created. Written {rows} rows.")
        return rows

    # Subsequent writes — delete existing partition then append
    dt = DeltaTable.forName(spark, BHAVCOPY_TABLE)
    existing = spark.sql(
        f"SELECT COUNT(*) AS n FROM {BHAVCOPY_TABLE} WHERE trade_date = '{trade_date}'"
    ).collect()[0]["n"]

    if existing > 0:
        print(f"   🔄 Re-run detected: deleting {existing} existing rows for {trade_date}")
        dt.delete(F.col("trade_date") == F.lit(str(trade_date)).cast(DateType()))

    (sdf.write
         .format("delta")
         .mode("append")
         .saveAsTable(BHAVCOPY_TABLE))

    print(f"   ✅ Written {rows} rows for {trade_date}")
    return rows


def write_audit(
    trade_date:   date,
    status:       str,
    batch_id:     str,
    source_url:   str   = "",
    rows_raw:     int   = 0,
    rows_series:  int   = 0,
    rows_loaded:  int   = 0,
    dl_secs:      float = 0.0,
    error_msg:    str   = "",
):
    """Append one row to the audit table. Always succeeds (best-effort)."""
    try:
        row = Row(
            trade_date         = trade_date,
            load_ts            = datetime.utcnow(),
            status             = status,
            source_url         = source_url,
            rows_raw           = rows_raw,
            rows_series_filter = rows_series,
            rows_loaded        = rows_loaded,
            download_secs      = float(dl_secs),
            error_msg          = error_msg[:1000] if error_msg else "",
            batch_id           = batch_id,
        )
        adf = spark.createDataFrame([row])
        adf = adf.withColumn("trade_date", F.to_date(F.col("trade_date").cast("string")))

        adf.write \
           .format("delta") \
           .mode("append") \
           .saveAsTable(AUDIT_TABLE)

    except Exception as e:
        logger.error(f"Failed to write audit record: {e}")

# COMMAND ----------

# ── CELL 8: INCREMENTAL LOAD LOGIC ───────────────────────────────────────────
# Core rule: if a date is in audit with status=SUCCESS → skip (unless force=True)

def get_loaded_dates() -> Set[date]:
    """
    Read the audit table to find all successfully loaded dates.
    Returns empty set if table doesn't exist yet (first run).
    """
    try:
        rows = spark.sql(f"""
            SELECT DISTINCT trade_date
            FROM {AUDIT_TABLE}
            WHERE status = 'SUCCESS'
        """).collect()
        return {r["trade_date"] for r in rows}
    except Exception:
        return set()


def ingest_one_date(
    trade_date: date,
    session:    requests.Session,
    batch_id:   str,
    force:      bool = False,
) -> str:
    """
    Full pipeline for one date: Download → Validate → Write → Audit.

    Returns one of:
        'SUCCESS'        — loaded cleanly
        'SKIP_LOADED'    — already in Delta, skipped
        'SKIP_WEEKEND'   — Saturday or Sunday
        'HOLIDAY'        — NSE closed or data not published
        'FAILED'         — error after all retries
    """
    ds = trade_date.isoformat()

    # ── Weekend check ─────────────────────────────────────────────────────────
    if trade_date.weekday() >= 5:
        print(f"   ⏭  {ds} Saturday/Sunday — skip")
        write_audit(trade_date, "SKIP_WEEKEND", batch_id)
        return "SKIP_WEEKEND"

    # ── Already-loaded check ──────────────────────────────────────────────────
    if not force and trade_date in get_loaded_dates():
        print(f"   ⏭  {ds} already loaded — skip (pass force=True to reload)")
        return "SKIP_LOADED"

    print(f"\n{'─'*55}")
    print(f"📅 Ingesting {ds}")
    print(f"{'─'*55}")

    rows_raw = rows_series = rows_loaded = 0
    dl_secs  = 0.0
    url      = ""

    try:
        # ── Download ──────────────────────────────────────────────────────────
        raw_df, url, dl_secs = download_bhavcopy(trade_date, session)
        rows_raw = len(raw_df)

        # ── Transform ─────────────────────────────────────────────────────────
        clean_df, rows_raw, rows_series = validate_and_transform(
            raw_df, trade_date, batch_id, url
        )

        # ── Minimum row guard (prevents writing empty/truncated data) ─────────
        if rows_series < MIN_EXPECTED_EQ_ROWS:
            raise ValueError(
                f"Only {rows_series} rows after series filter — "
                f"expected at least {MIN_EXPECTED_EQ_ROWS}. "
                f"Possible truncated download or NSE format change."
            )

        # ── Write ─────────────────────────────────────────────────────────────
        rows_loaded = write_to_delta(clean_df, trade_date)

        # ── Audit ─────────────────────────────────────────────────────────────
        write_audit(trade_date, "SUCCESS", batch_id,
                    url, rows_raw, rows_series, rows_loaded, dl_secs)
        print(f"✅ {ds} — SUCCESS ({rows_loaded} rows, {dl_secs:.1f}s)")
        return "SUCCESS"

    except FileNotFoundError as e:
        msg = str(e)
        print(f"📆 {ds} — Holiday/unavailable: {msg}")
        write_audit(trade_date, "HOLIDAY", batch_id, url,
                    rows_raw, rows_series, 0, dl_secs, msg)
        return "HOLIDAY"

    except Exception as e:
        msg = str(e)
        print(f"❌ {ds} — FAILED: {msg}")
        write_audit(trade_date, "FAILED", batch_id, url,
                    rows_raw, rows_series, rows_loaded, dl_secs, msg)
        return "FAILED"


# COMMAND ----------

# ── CELL 9: HISTORICAL BACKFILL ──────────────────────────────────────────────
# Run ONCE on first setup to load 60 trading days of history.

def run_historical_backfill(calendar_days: int = 90, force: bool = False) -> dict:
    """
    Download last N calendar days (~60 trading days) of bhavcopy.

    Safe to re-run:
      - Already-loaded dates are skipped automatically
      - Pass force=True to re-download everything (e.g., schema migration)

    Inter-request delay of 2–4s respects NSE's servers.
    Session is refreshed every 10 downloads to avoid cookie expiry.

    Returns: summary dict with counts per status
    """
    today     = date.today()
    end_date  = today - timedelta(days=1)          # Yesterday (today not yet available)
    start_date = end_date - timedelta(days=calendar_days)
    trading_days = get_trading_days(start_date, end_date)

    batch_id = f"backfill_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}"
    total    = len(trading_days)

    print(f"{'='*55}")
    print(f"🚀 HISTORICAL BACKFILL")
    print(f"   Period      : {start_date} → {end_date}")
    print(f"   Trading days: {total}")
    print(f"   Force reload: {force}")
    print(f"   Batch ID    : {batch_id}")
    print(f"{'='*55}")

    session = get_nse_session()
    counts  = {"SUCCESS": 0, "SKIP_LOADED": 0, "SKIP_WEEKEND": 0,
               "HOLIDAY": 0, "FAILED": 0}
    failed_dates = []

    for i, td in enumerate(trading_days, 1):
        print(f"\n[{i:>3}/{total}]", end=" ")
        status = ingest_one_date(td, session, batch_id, force=force)
        counts[status] = counts.get(status, 0) + 1

        if status == "FAILED":
            failed_dates.append(td)

        # Polite delay — skip for already-loaded/weekend
        if status not in ("SKIP_LOADED", "SKIP_WEEKEND"):
            sleep = random.uniform(2.0, 4.0)
            time.sleep(sleep)

        # Refresh NSE session every 10 actual downloads
        if i % 10 == 0 and status not in ("SKIP_LOADED", "SKIP_WEEKEND"):
            print(f"\n🔄 Refreshing NSE session...")
            session = get_nse_session()

    # ── Summary ───────────────────────────────────────────────────────────────
    print(f"\n{'='*55}")
    print(f"📊 BACKFILL COMPLETE")
    print(f"{'='*55}")
    for k, v in counts.items():
        icon = {"SUCCESS":"✅","SKIP_LOADED":"⏭ ","HOLIDAY":"📆",
                "FAILED":"❌","SKIP_WEEKEND":"⏭ "}.get(k, "  ")
        print(f"   {icon} {k:<15} : {v}")

    if failed_dates:
        print(f"\n⚠️  FAILED DATES — retry with force=True:")
        for d in failed_dates:
            print(f"      {d.isoformat()}")

    return counts


# COMMAND ----------

# ── CELL 10: DAILY INCREMENTAL LOAD ──────────────────────────────────────────
# Called by scheduled Databricks Job at 16:30 IST every weekday

def run_daily_load():
    """
    Daily entry point:
      1. Check if today is a trading day
      2. Check if data likely available (after 4:30 PM IST)
      3. Download, transform, write, audit
      4. Run quality check
      5. Optimize today's partition
    """
    import pytz
    today   = date.today()
    ist     = pytz.timezone("Asia/Kolkata")
    now_ist = datetime.now(ist)

    print(f"🔄 Daily bhavcopy load — {today} ({now_ist.strftime('%H:%M IST')})")

    # Trading day check
    if not is_trading_day(today):
        reason = "weekend" if today.weekday() >= 5 else f"NSE holiday ({NSE_HOLIDAYS.get(today,'?')})"
        print(f"📆 Today is {reason}. No load needed.")
        return

    # Time check — NSE publishes after ~4:30 PM IST
    if now_ist.hour < 16 or (now_ist.hour == 16 and now_ist.minute < 25):
        print(f"⏰ Too early ({now_ist.strftime('%H:%M IST')}). "
              f"NSE bhavcopy typically available after 4:30 PM IST.")
        print("   Consider scheduling this job at 4:45 PM IST or later.")

    batch_id = f"daily_{today.strftime('%Y%m%d')}_{now_ist.strftime('%H%M%S')}"
    session  = get_nse_session()
    status   = ingest_one_date(today, session, batch_id, force=False)

    if status == "SUCCESS":
        print(f"\n🔧 Optimizing partition {today}...")
        spark.sql(f"""
            OPTIMIZE {BHAVCOPY_TABLE}
            WHERE trade_date = '{today}'
        """)
        run_quality_check(today)
        print_daily_summary(today)


def print_daily_summary(trade_date: date):
    """Quick market summary for the loaded date."""
    print(f"\n📈 Market summary — {trade_date}")
    spark.sql(f"""
        SELECT
            COUNT(DISTINCT symbol)                          AS total_symbols,
            SUM(CASE WHEN is_bullish THEN 1 ELSE 0 END)    AS up_stocks,
            SUM(CASE WHEN NOT is_bullish THEN 1 ELSE 0 END) AS down_stocks,
            ROUND(AVG(deliv_per), 2)                        AS avg_delivery_pct,
            ROUND(AVG(price_change_pct), 3)                 AS avg_price_chg_pct,
            ROUND(SUM(turnover_lacs) / 100, 0)              AS total_turnover_cr
        FROM {BHAVCOPY_TABLE}
        WHERE trade_date = '{trade_date}'
        AND   series     = 'EQ'
    """).show(truncate=False)


# COMMAND ----------

# ── CELL 11: DATA QUALITY CHECKS ────────────────────────────────────────────
# Run after every load. Flags data issues before Silver layer consumes them.

def run_quality_check(trade_date: date = None) -> bool:
    """
    Validate data integrity for a given date.

    Checks:
      1. Minimum symbol count (>= 1,500 EQ stocks expected)
      2. Zero invalid prices (high < low, close <= 0)
      3. Zero delivery_per > 100
      4. Reasonable avg delivery % (typically 30–70%)
      5. No null close prices
      6. Audit table matches row count

    Returns True if all critical checks pass.
    """
    if trade_date is None:
        trade_date = spark.sql(
            f"SELECT MAX(trade_date) AS d FROM {BHAVCOPY_TABLE}"
        ).collect()[0]["d"]

    print(f"\n🔍 Quality Check — {trade_date}")
    print(f"{'─'*50}")

    stats = spark.sql(f"""
        SELECT
            COUNT(DISTINCT symbol)                              AS total_symbols,
            COUNT(*)                                            AS total_rows,
            SUM(CASE WHEN close_price IS NULL  THEN 1 ELSE 0 END) AS null_close,
            SUM(CASE WHEN close_price <= 0     THEN 1 ELSE 0 END) AS zero_price,
            SUM(CASE WHEN high_price < low_price THEN 1 ELSE 0 END) AS inverted_hl,
            SUM(CASE WHEN deliv_per > 100      THEN 1 ELSE 0 END) AS del_over_100,
            SUM(CASE WHEN deliv_per IS NULL    THEN 1 ELSE 0 END) AS null_deliv,
            ROUND(AVG(deliv_per), 2)                           AS avg_delivery,
            ROUND(MIN(close_price), 2)                         AS min_price,
            ROUND(MAX(close_price), 2)                         AS max_price
        FROM {BHAVCOPY_TABLE}
        WHERE trade_date = '{trade_date}'
        AND   series     = 'EQ'
    """).collect()[0]

    checks = [
        # (name, value, is_ok_fn, critical?)
        ("Total EQ symbols",       stats["total_symbols"], lambda x: x >= 1500,  True),
        ("Null close prices",      stats["null_close"],    lambda x: x == 0,     True),
        ("Zero/neg prices",        stats["zero_price"],    lambda x: x == 0,     True),
        ("High < Low rows",        stats["inverted_hl"],   lambda x: x == 0,     True),
        ("Delivery % > 100",       stats["del_over_100"],  lambda x: x == 0,     True),
        ("Null delivery rows",     stats["null_deliv"],    lambda x: x < 500,    False),
        ("Avg delivery % (30–70)", stats["avg_delivery"],  lambda x: 20 < x < 80, False),
    ]

    all_critical_pass = True
    for name, val, ok_fn, critical in checks:
        ok     = ok_fn(val) if val is not None else False
        icon   = "✅" if ok else ("❌" if critical else "⚠️ ")
        label  = "(CRITICAL)" if critical and not ok else ""
        print(f"   {icon} {name:<28} : {val}  {label}")
        if critical and not ok:
            all_critical_pass = False

    print(f"\n   Price range   : ₹{stats['min_price']:,.2f} – ₹{stats['max_price']:,.2f}")
    print(f"   Avg delivery  : {stats['avg_delivery']}%")
    print(f"{'─'*50}")

    if all_critical_pass:
        print("✅ All critical checks passed. Data ready for Silver layer.")
    else:
        print("❌ Critical check(s) FAILED. Investigate before Silver processing.")

    return all_critical_pass


# COMMAND ----------

# DBTITLE 1,Back FIll   Execution
# # ── CELL 11: BACKFILL MISSED TRADING DAYS ────────────────────────────────────
# # Run after the cells that define ingest_one_date, get_nse_session,
# # is_trading_day, run_quality_check, NSE_HOLIDAYS and BHAVCOPY_TABLE.
# import time
# from datetime import date, datetime, timedelta

# def run_backfill(start_date: date, end_date: date, dry_run: bool = True):
#     """Load every missing trading day in [start_date, end_date], oldest first."""
#     days     = (start_date + timedelta(n) for n in range((end_date - start_date).days + 1))
#     expected = [d for d in days if is_trading_day(d)]

#     loaded = {r.d for r in spark.sql(f"""
#         SELECT DISTINCT CAST(trade_date AS DATE) AS d
#         FROM {BHAVCOPY_TABLE}
#         WHERE trade_date BETWEEN '{start_date}' AND '{end_date}'
#     """).collect()}

#     missing = [d for d in expected if d not in loaded]
#     print(f"Trading days: {len(expected)} | already loaded: "
#           f"{len(expected) - len(missing)} | to load: {len(missing)}")
#     for d in missing:
#         print(f"   {d:%a %d-%b-%Y}")

#     if dry_run or not missing:
#         return missing

#     session, results = get_nse_session(), {}
#     for d in missing:
#         for attempt in (1, 2):
#             batch_id = f"backfill_{d:%Y%m%d}_{datetime.now():%H%M%S}"
#             try:
#                 status = ingest_one_date(d, session, batch_id, force=False)
#             except Exception as e:
#                 status = f"ERROR: {e}"
#             if status == "SUCCESS" or attempt == 2:
#                 break
#             time.sleep(10)
#             session = get_nse_session()      # NSE cookies can expire
#         results[d] = status
#         if status == "SUCCESS":
#             run_quality_check(d)
#         time.sleep(3)                        # be gentle with NSE

#     if "SUCCESS" in results.values():
#         spark.sql(f"""
#             OPTIMIZE {BHAVCOPY_TABLE}
#             WHERE trade_date BETWEEN '{start_date}' AND '{end_date}'
#         """)

#     print("\nBackfill result")
#     for d, s in results.items():
#         print(f"   {d}  {s}")
#     return [d for d, s in results.items() if s != "SUCCESS"]   # dates still to fix


# def check_load(start_date: date, end_date: date):
#     """One row per date: spot missing days, short files, empty delivery %."""
#     spark.sql(f"""
#         SELECT trade_date,
#                COUNT(*)                                              AS total_rows,
#                SUM(CASE WHEN series = 'EQ' THEN 1 ELSE 0 END)        AS eq_rows,
#                SUM(CASE WHEN series = 'EQ' AND deliv_per IS NULL
#                         THEN 1 ELSE 0 END)                           AS eq_null_deliv
#         FROM {BHAVCOPY_TABLE}
#         WHERE trade_date BETWEEN '{start_date}' AND '{end_date}'
#         GROUP BY trade_date
#         ORDER BY trade_date
#     """).show(50, truncate=False)


# start, end = date(2026, 11, 13), date(2026, 11, 26)

# print(is_trading_day(date(2026, 11, 24)))   # should print False
# run_backfill(start, end)                    # dry run: lists dates, loads nothing
# run_backfill(start, end, dry_run=False)     # actual load
# check_load(date(2026, 11, 12), end)         # expect 10 dates, including the 12th

# COMMAND ----------

# DBTITLE 1,Daily  Run
# ── CELL 12: MAIN EXECUTION ───────────────────────────────────────────────────
# Choose the mode for this run. Uncomment exactly ONE block.

# ═══════════════════════════════════════════════════════
# MODE A — FIRST TIME SETUP (run this ONCE)
# Creates tables + loads 60 trading days of history
# ═══════════════════════════════════════════════════════
# setup_schemas()
# run_historical_backfill(calendar_days=HISTORICAL_CALENDAR_DAYS, force=False)
# run_quality_check()

# ═══════════════════════════════════════════════════════
# MODE B — DAILY SCHEDULED JOB
# Databricks job calls this every weekday at 16:45 IST
# ═══════════════════════════════════════════════════════
run_daily_load()

# ═══════════════════════════════════════════════════════
# MODE C — MANUAL RECOVERY (specific date re-load)
# Use when a date failed or data was corrupted
# ═══════════════════════════════════════════════════════
# recover_date = date(2026, 11, 9)
# session = get_nse_session()
# batch_id = f"recovery_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}"
# ingest_one_date(recover_date, session, batch_id, force=True)
# run_quality_check(recover_date)

# ═══════════════════════════════════════════════════════
# MODE D — INSPECT WHAT IS IN YOUR BRONZE TABLE
# ═══════════════════════════════════════════════════════
# spark.sql(f"""
#     SELECT
#         trade_date,
#         COUNT(DISTINCT symbol) AS symbols,
#         ROUND(AVG(deliv_per), 1) AS avg_del_pct,
#         SUM(CASE WHEN is_bullish THEN 1 ELSE 0 END) AS up,
#         SUM(CASE WHEN NOT is_bullish THEN 1 ELSE 0 END) AS dn,
#         ROUND(SUM(turnover_lacs)/100) AS turnover_cr
#     FROM {BHAVCOPY_TABLE}
#     WHERE series = 'EQ'
#     GROUP BY trade_date
#     ORDER BY trade_date DESC
#     LIMIT 15
# """).show()

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT MIN(trade_date), MAX(trade_date), COUNT(DISTINCT trade_date) AS trading_days
# MAGIC FROM bronze_swing.nse_bhavcopy WHERE series = 'EQ'

# COMMAND ----------


# ═══════════════════════════════════════════════════════
#MODE D — INSPECT WHAT IS IN YOUR BRONZE TABLE
# ═══════════════════════════════════════════════════════
spark.sql(f"""
    SELECT
        trade_date,
        COUNT(DISTINCT symbol) AS symbols,
        ROUND(AVG(deliv_per), 1) AS avg_del_pct,
        SUM(CASE WHEN is_bullish THEN 1 ELSE 0 END) AS up,
        SUM(CASE WHEN NOT is_bullish THEN 1 ELSE 0 END) AS dn,
        ROUND(SUM(turnover_lacs)/100) AS turnover_cr
    FROM {BHAVCOPY_TABLE}
    WHERE series = 'EQ'
    GROUP BY trade_date
    ORDER BY trade_date DESC
    LIMIT 15
""").show()

# COMMAND ----------



# COMMAND ----------

# # ── DATA VERIFICATION: Check bhavcopy data loaded correctly ─────────────────

# print("=" * 70)
# print("1) OVERALL DATE RANGE & TOTAL ROWS")
# print("=" * 70)
# spark.sql(f"""
#     SELECT
#         MIN(trade_date)                          AS first_date,
#         MAX(trade_date)                          AS last_date,
#         COUNT(DISTINCT trade_date)                AS distinct_dates,
#         COUNT(*)                                  AS total_rows,
#         COUNT(DISTINCT symbol)                    AS distinct_symbols
#     FROM {BHAVCOPY_TABLE}
# """).show(truncate=False)

# print("\n" + "=" * 70)
# print("2) MONTHLY BREAKDOWN — rows, dates, symbols per month")
# print("=" * 70)
# spark.sql(f"""
#     SELECT
#         DATE_TRUNC('month', trade_date)           AS month,
#         COUNT(DISTINCT trade_date)                AS trading_dates,
#         COUNT(*)                                  AS total_rows,
#         SUM(CASE WHEN series = 'EQ' THEN 1 ELSE 0 END) AS eq_rows,
#         SUM(CASE WHEN series = 'BE' THEN 1 ELSE 0 END) AS be_rows,
#         SUM(CASE WHEN series = 'BZ' THEN 1 ELSE 0 END) AS bz_rows,
#         COUNT(DISTINCT symbol)                    AS distinct_symbols,
#         ROUND(AVG(CASE WHEN series='EQ' THEN deliv_per END), 2) AS avg_eq_deliv_pct,
#         ROUND(SUM(turnover_lacs)/100, 0)          AS turnover_cr
#     FROM {BHAVCOPY_TABLE}
#     GROUP BY DATE_TRUNC('month', trade_date)
#     ORDER BY month
# """).show(truncate=False, n=100)

# print("\n" + "=" * 70)
# print("3) SEPTEMBER 2025 — DAILY DETAIL")
# print("=" * 70)
# spark.sql(f"""
#     SELECT
#         trade_date,
#         COUNT(DISTINCT symbol)                    AS symbols,
#         SUM(CASE WHEN series = 'EQ' THEN 1 ELSE 0 END) AS eq_rows,
#         SUM(CASE WHEN series = 'BE' THEN 1 ELSE 0 END) AS be_rows,
#         SUM(CASE WHEN series = 'BZ' THEN 1 ELSE 0 END) AS bz_rows,
#         ROUND(AVG(CASE WHEN series='EQ' THEN deliv_per END), 2) AS avg_deliv_pct,
#         ROUND(SUM(turnover_lacs)/100, 0)           AS turnover_cr,
#         SUM(CASE WHEN is_bullish THEN 1 ELSE 0 END) AS up_stocks,
#         SUM(CASE WHEN NOT is_bullish THEN 1 ELSE 0 END) AS down_stocks
#     FROM {BHAVCOPY_TABLE}
#     WHERE trade_date >= '2025-09-01'
#       AND trade_date <  '2025-10-01'
#     GROUP BY trade_date
#     ORDER BY trade_date
# """).show(truncate=False, n=50)

# print("\n" + "=" * 70)
# print("4) WEEKDAY DISTRIBUTION (check no weekend data sneaked in)")
# print("=" * 70)
# spark.sql(f"""
#     SELECT
#         DATE_FORMAT(trade_date, 'EEEE')           AS weekday,
#         COUNT(DISTINCT trade_date)                AS date_count
#     FROM {BHAVCOPY_TABLE}
#     GROUP BY DATE_FORMAT(trade_date, 'EEEE')
#     ORDER BY date_count DESC
# """).show(truncate=False)

# print("\n" + "=" * 70)
# print("5) DATA QUALITY RED FLAGS (across all loaded dates)")
# print("=" * 70)
# spark.sql(f"""
#     SELECT
#         trade_date,
#         COUNT(DISTINCT symbol)                    AS symbols,
#         SUM(CASE WHEN close_price IS NULL THEN 1 ELSE 0 END)  AS null_close,
#         SUM(CASE WHEN close_price <= 0 THEN 1 ELSE 0 END)    AS zero_neg_close,
#         SUM(CASE WHEN high_price < low_price THEN 1 ELSE 0 END) AS inverted_hl,
#         SUM(CASE WHEN deliv_per > 100 THEN 1 ELSE 0 END)      AS deliv_over_100
#     FROM {BHAVCOPY_TABLE}
#     WHERE series = 'EQ'
#     GROUP BY trade_date
#     HAVING null_close > 0 OR zero_neg_close > 0 OR inverted_hl > 0 OR deliv_over_100 > 0
#     ORDER BY trade_date
# """).show(truncate=False, n=100)

# print("\n  (No rows above = no quality issues found ✓)")

# print("\n" + "=" * 70)
# print("6) DUPLICATE CHECK — same symbol+series+trade_date appearing >1 time")
# print("=" * 70)
# spark.sql(f"""
#     SELECT trade_date, COUNT(*) AS dup_count
#     FROM (
#         SELECT trade_date, symbol, series, COUNT(*) AS c
#         FROM {BHAVCOPY_TABLE}
#         GROUP BY trade_date, symbol, series
#         HAVING c > 1
#     )
#     GROUP BY trade_date
#     ORDER BY trade_date
# """).show(truncate=False)

# print("\n  (No rows above = no duplicates ✓)")

# print("\n" + "=" * 70)
# print("7) AUDIT TABLE SUMMARY — load status per month")
# print("=" * 70)
# spark.sql(f"""
#     SELECT
#         DATE_TRUNC('month', trade_date)           AS month,
#         status,
#         COUNT(*)                                  AS count,
#         SUM(rows_loaded)                          AS rows_loaded,
#         ROUND(AVG(download_secs), 1)             AS avg_dl_secs
#     FROM {AUDIT_TABLE}
#     GROUP BY DATE_TRUNC('month', trade_date), status
#     ORDER BY month, status
# """).show(truncate=False, n=100)

# print("\n" + "=" * 70)
# print("8) GAP DETECTION — missing trading dates per month")
# print("=" * 70)
# # Compare expected trading days vs actual loaded dates
# NSE_CALENDAR_TABLE = None  # Set to a holiday calendar table name if available

# all_months = spark.sql(f"""
#     SELECT DISTINCT DATE_TRUNC('month', trade_date) AS month
#     FROM {BHAVCOPY_TABLE}
#     ORDER BY month
# """).collect()

# for row in all_months:
#     m = row['month']
#     m_end = spark.sql(f"SELECT LAST_DAY('{m}') AS d").collect()[0]['d']
#     expected = spark.sql(f"""
#         SELECT COUNT(*) AS n
#         FROM ({NSE_CALENDAR_TABLE or '(SELECT 1)'})
#         WHERE holiday_date >= '{m}'
#           AND holiday_date <= '{m_end}'
#     """).collect()[0]['n'] if NSE_CALENDAR_TABLE else 0
#     # Simple weekday count minus holidays is complex; just show actual vs all weekdays
#     actual = spark.sql(f"""
#         SELECT COUNT(DISTINCT trade_date) AS n
#         FROM {BHAVCOPY_TABLE}
#         WHERE trade_date >= '{m}' AND trade_date <= '{m_end}'
#     """).collect()[0]['n']
#     # Count weekdays in the month
#     weekdays = spark.sql(f"""
#         SELECT SIZE(
#             SEQUENCE(
#                 '{m}'::date,
#                 '{m_end}'::date,
#                 INTERVAL 1 DAY
#             )
#         ) AS total_days
#     """).collect()[0]['total_days']
#     # Subtract weekends (rough: every month has ~8-10 weekend days)
#     weekday_count = spark.sql(f"""
#         SELECT SIZE(
#             FILTER(
#                 SEQUENCE('{m}'::date, '{m_end}'::date, INTERVAL 1 DAY),
#                 x -> DATE_FORMAT(x, 'EEEE') NOT IN ('Saturday','Sunday')
#             )
#         ) AS wd
#     """).collect()[0]['wd']
#     gap = weekday_count - actual
#     flag = " ✓" if gap == 0 else f" ⚠️  {gap} dates missing"
#     print(f"   {str(m)[:7]}  weekdays={weekday_count:>2}  loaded={actual:>2}  gap={gap:>2}  {flag}")

# print("\n✅ Verification complete. Review the sections above.")


# COMMAND ----------

# MAGIC %md
# MAGIC ## Databricks Job Schedule
# MAGIC
# MAGIC **Job name**: `bronze_nse_bhavcopy_daily`
# MAGIC
# MAGIC | Setting | Value |
# MAGIC |---------|-------|
# MAGIC | Schedule | `45 11 * * 1-5` (11:45 UTC = 16:45 IST, Mon–Fri) |
# MAGIC | Task | Run this notebook (Mode B active) |
# MAGIC | Cluster | Single-node, DBR 13+ |
# MAGIC | Timeout | 30 minutes |
# MAGIC | Retry | 2 retries on failure, 10 min gap |
# MAGIC | Alerts | Email on failure |
# MAGIC
# MAGIC **Note**: Run Mode A manually first from your laptop/cluster.
# MAGIC After that, the job takes over and runs Mode B automatically.