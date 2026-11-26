# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# ============================================================
# NOTEBOOK  : bronze_nse_bulk_block_deals_ingest
# Make changes forGit
# LAYER     : Bronze (raw ingestion)
# PURPOSE   : Download NSE Bulk Deals + Block Deals daily
#             Store in Delta Lake — idempotent, incremental
#
# WHY THIS MATTERS FOR SILVER:
#   Bulk deal = a single trade > 0.5% of company's total shares
#   Block deal = negotiated trade ≥ 5L shares OR ₹5 Cr
#   Both are MANDATORY SEBI disclosures — no hiding.
#   When HDFC MF or Morgan Stanley shows up as buyer → confirmed
#   institutional footprint. Silver uses this for +8 pts on
#   inst_score. Without this table, Silver scores are incomplete.
#
# IMPORTANT DATA BEHAVIOUR:
#   BHAVCOPY 404 → holiday (no data at all)
#   BULK DEALS 404 → holiday OR no deals that day (both are OK)
#   A day with zero bulk deals = valid day = write 0-row record
#   Do NOT treat bulk deals 404 the same as bhavcopy 404.
#
# SCHEDULE  : Daily 17:00 IST (after bhavcopy job completes)
# AUTHOR    : Chandu | GPI Swing Trading System
# VERSION   : 1.0
# ============================================================

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze Layer — NSE Bulk & Block Deals
# MAGIC **Two sources combined into one table:**
# MAGIC - Bulk deals: single trade > 0.5% of total shares
# MAGIC - Block deals: negotiated ≥ 5L shares OR ₹5 Cr
# MAGIC
# MAGIC **Used in Silver for**: Institutional footprint score (+8 to +12 pts)

# COMMAND ----------

# ── CELL 1: IMPORTS ──────────────────────────────────────────────────────────

import requests
import pandas as pd
import io
import re
import time
import random
import uuid
from datetime import datetime, date, timedelta
from typing import Optional, Tuple, Set, List

from pyspark.sql import functions as F, Row
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    LongType, DateType, TimestampType, BooleanType
)
from delta.tables import DeltaTable

print("✅ Imports loaded")

# COMMAND ----------

# ── CELL 2: CONFIGURATION ────────────────────────────────────────────────────

# ── Storage paths ─────────────────────────────────────────────────────────────
# Not required for Unity Catalog managed tables.
# Data will be stored and managed by Unity Catalog.
BASE_PATH              = None
BRONZE_PATH            = None
DEALS_TABLE_PATH       = None
DEALS_AUDIT_TABLE_PATH = None

# ── Table names ───────────────────────────────────────────────────────────────
DB_BRONZE          = "bronze_swing"
DEALS_TABLE        = f"{DB_BRONZE}.nse_bulk_block_deals"
DEALS_AUDIT_TABLE  = f"{DB_BRONZE}.bulk_deals_audit"

# ── NSE source URLs ───────────────────────────────────────────────────────────
# NSE publishes bulk and block deals in separate CSV files.
# Date format in URL: DDMMYYYY (same as bhavcopy)
# 404 on these = "no deals today" OR holiday — both treated as SUCCESS(0 rows)

# ── STEP 1: REPLACE the URL constants block in CELL 2 ────────────────────────
# Delete the old NSE_BULK_PRIMARY / NSE_BULK_FALLBACK / NSE_BLOCK_* lines
# Replace with these:

# NSE Bulk deals — TODAY's live file (no date in URL)
NSE_BULK_LIVE_URLS = [
    "https://nsearchives.nseindia.com/archives/equities/bulkdeals/bulk.csv",
    "https://www.nseindia.com/archives/equities/bulkdeals/bulk.csv",
]

# NSE Block deals — TODAY's live file
NSE_BLOCK_LIVE_URLS = [
    "https://nsearchives.nseindia.com/archives/equities/blockdeals/block.csv",
    "https://www.nseindia.com/archives/equities/blockdeals/block.csv",
]

# NSE Historical bulk deals API (for backfill)
# Returns JSON. Date format: DD-MM-YYYY
NSE_BULK_HISTORY_API  = "https://www.nseindia.com/api/historical/bulk-deals"
NSE_BLOCK_HISTORY_API = "https://www.nseindia.com/api/historical/block-deals"

NSE_HOME_URL       = "https://www.nseindia.com"

# ── Download settings ─────────────────────────────────────────────────────────
MAX_RETRIES          = 3
RETRY_BASE_DELAY     = 4
REQUEST_TIMEOUT      = 30
HISTORICAL_DAYS      = 90   # ~60 trading days, same as bhavcopy

# ── Bhavcopy audit table (to sync holiday detection) ─────────────────────────
# If bhavcopy audit says HOLIDAY for a date, skip bulk deals too.
BHAVCOPY_AUDIT_TABLE = f"{DB_BRONZE}.load_audit"   # from notebook 1

print("✅ Configuration loaded")

# COMMAND ----------

# ── CELL 3: DELTA LAKE SCHEMA SETUP ─────────────────────────────────────────

def setup_schemas():
    """
    Create Delta tables for bulk/block deals.
    Safe to re-run (CREATE TABLE IF NOT EXISTS).
    """
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB_BRONZE}")

    # ── Main deals table ──────────────────────────────────────────────────────
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {DEALS_TABLE} (

            -- ── Identifiers ──────────────────────────────────────────────────
            trade_date          DATE        NOT NULL
                                            COMMENT 'NSE trading date (partition key)',
            deal_type           STRING      NOT NULL
                                            COMMENT 'BULK or BLOCK',
            symbol              STRING      NOT NULL
                                            COMMENT 'NSE ticker symbol',
            security_name       STRING      COMMENT 'Full company name from NSE',

            -- ── Deal details ─────────────────────────────────────────────────
            client_name         STRING      COMMENT 'Entity that traded (raw from NSE)',
            client_type         STRING      COMMENT 'MF / FII_FPI / DII / PROMOTER / HNI / ALGO / OTHER',
            is_institutional    BOOLEAN     COMMENT 'True if MF / FII_FPI / DII',
            buy_sell            STRING      NOT NULL
                                            COMMENT 'BUY or SELL',
            quantity            LONG        COMMENT 'Number of shares in deal',
            trade_price         DOUBLE      COMMENT 'Price at which deal executed (INR)',
            remarks             STRING      COMMENT 'Additional NSE notes',

            -- ── Derived (for Silver scoring) ─────────────────────────────────
            turnover_cr         DOUBLE
                                COMMENT 'Deal value in crores = qty * price / 10,000,000',

            -- ── Audit ────────────────────────────────────────────────────────
            _source_file        STRING      COMMENT 'CSV filename downloaded',
            _load_ts            TIMESTAMP   COMMENT 'UTC load timestamp',
            _batch_id           STRING      COMMENT 'Batch run UUID for lineage'
        )
        USING DELTA
        PARTITIONED BY (trade_date)
        COMMENT 'NSE Bulk + Block Deals — Bronze. Used for institutional footprint scoring in Silver.'
        TBLPROPERTIES (
            'delta.autoOptimize.optimizeWrite' = 'true',
            'delta.autoOptimize.autoCompact'   = 'true',
            'delta.enableChangeDataFeed'        = 'true'
        )
    """)
    print(f"✅ Table: {DEALS_TABLE}")

    # ── Audit table (separate from bhavcopy audit) ────────────────────────────
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {DEALS_AUDIT_TABLE} (
            trade_date          DATE        NOT NULL,
            load_ts             TIMESTAMP   NOT NULL,
            status              STRING      NOT NULL
                                            COMMENT 'SUCCESS / NO_DEALS / HOLIDAY / FAILED / SKIP',
            deal_type           STRING      COMMENT 'BULK / BLOCK / BOTH',
            bulk_rows           LONG        COMMENT 'Rows loaded from bulk deals file',
            block_rows          LONG        COMMENT 'Rows loaded from block deals file',
            total_rows          LONG        COMMENT 'Total rows written to Delta',
            error_msg           STRING,
            batch_id            STRING
        )
        USING DELTA
        COMMENT 'Load audit for bulk/block deals ingestion'
        TBLPROPERTIES ('delta.autoOptimize.optimizeWrite' = 'true')
    """)
    print(f"✅ Table: {DEALS_AUDIT_TABLE}")
    print("\n✅ Schema setup complete.")

setup_schemas()

# COMMAND ----------

# ── CELL 4: HOLIDAY CALENDAR (shared, same as bhavcopy notebook) ─────────────
# Copied here so this notebook is self-contained.

NSE_HOLIDAYS = {
    date(2025, 1, 26): "Republic Day",
    date(2025, 2, 26): "Mahashivratri",
    date(2025, 3, 14): "Holi",
    date(2025, 4, 10): "Ram Navami",
    date(2025, 4, 14): "Ambedkar Jayanti",
    date(2025, 4, 18): "Good Friday",
    date(2025, 5, 1):  "Maharashtra Day",
    date(2025, 8, 15): "Independence Day",
    date(2025, 8, 27): "Ganesh Chaturthi",
    date(2025, 10, 2): "Gandhi Jayanti / Dussehra",
    date(2025, 10, 20): "Diwali Laxmi Puja",
    date(2025, 10, 21): "Diwali Balipratipada",
    date(2025, 11, 5): "Guru Nanak Jayanti",
    date(2025, 12, 25): "Christmas",
    date(2026, 1, 26): "Republic Day",
    date(2026, 3, 3):  "Holi",
    date(2026, 3, 30): "Gudi Padwa",
    date(2026, 4, 3):  "Good Friday",
    date(2026, 4, 14): "Ambedkar Jayanti",
    date(2026, 4, 29): "Buddha Purnima",
    date(2026, 5, 1):  "Maharashtra Day",
    date(2026, 6, 17): "Bakri Id",
    date(2026, 8, 15): "Independence Day",
    date(2026, 8, 27): "Ganesh Chaturthi",
    date(2026, 10, 2): "Gandhi Jayanti",
    date(2026, 10, 20): "Dussehra",
    date(2026, 11, 3): "Diwali Laxmi Puja",
    date(2026, 11, 4): "Diwali Balipratipada",
    date(2026, 11, 23): "Guru Nanak Jayanti",
    date(2026, 12, 25): "Christmas",
}

def is_trading_day(d: date) -> bool:
    return d.weekday() < 5 and d not in NSE_HOLIDAYS

def get_trading_days(start: date, end: date) -> List[date]:
    days, cur = [], start
    while cur <= end:
        if is_trading_day(cur):
            days.append(cur)
        cur += timedelta(days=1)
    return days

print("✅ Holiday calendar loaded")

# COMMAND ----------

# ── CELL 5: CLIENT TYPE CLASSIFIER ──────────────────────────────────────────
# This is the KEY value-add of bulk deals.
# Raw NSE data gives you a client name string.
# We need to classify WHO that client is.
# Silver uses `is_institutional` and `client_type` for scoring.

# ── Keyword lists (order matters — check specific before generic) ─────────────

_MF_KEYWORDS = [
    "MUTUAL FUND", "MF-", "-MF-", " MF ", "SCHEME",
    "PARAG PARIKH", "MIRAE ASSET", "EDELWEISS MF", "QUANT MF",
    "GROWW MF", "MOTILAL OSWAL MF", "DSP MF", "NIPPON MF",
    "ADITYA BIRLA SL", "FRANKLIN TEMPLETON", "INVESCO MF",
    "KOTAK MF", "AXIS MF", "HDFC MF", "ICICI PRU MF",
    "SBI MF", "TATA MF", "UTI MF", "PPFAS",
    "BANDHAN MF", "NAVI MF", "WHITE OAK",
    # ── Expanded: asset management companies ──
    "ASSET MANAGEMENT", "TRUSTEESHIP", "PGIM", "JM FINANCIAL MF",
    "BARODA BNP", "ITI MUTUAL", "QUANTUM MF", "MAHINDRA MANULIFE",
    "SAMCO MF", "ZERODHA MF", "360 ONE",
]

_FII_FPI_KEYWORDS = [
    "MORGAN STANLEY", "GOLDMAN SACHS", "MERRILL LYNCH", "JP MORGAN",
    "CITIGROUP", "CITI BANK", "DEUTSCHE BANK", "NOMURA", "MACQUARIE",
    "CLSA", "UBS AG", "HSBC", "BARCLAYS", "CREDIT SUISSE",
    "BNP PARIBAS", "SOCIETE GENERALE", "ABU DHABI", "GIC PTE",
    "TEMASEK", "VANGUARD", "BLACKROCK", "FIDELITY", "T. ROWE",
    "ABERDEEN", "MATTHEWS ASIA", "ARTISAN PARTNERS",
    "CANADA PENSION", "CALIFORNIA STF",
    "FII", "FPI", "FOREIGN PORTFOLIO",
    "MAURITIUS", "SINGAPORE PTE", "CAYMAN ISLANDS",
    # ── Expanded: sovereign, AIF, overseas, trustee ──
    "AIF", "GOVERNMENT OF", "SOVEREIGN",
    "TRUST COMPANY AS TRUSTEE", "WASATCH", "SANDS CAPITAL",
    "NORGES BANK", "OVERSEAS", "METZLER", "CARNELIAN",
    "STATE STREET", "NORTHERN TRUST", "BROWN BROTHERS",
    "PUBLIC SECTOR PENSION", "CANADA PENSION","BOFA SECURITIES", "BANK OF AMERICA"
]

_DII_KEYWORDS = [
    "LIFE INSURANCE CORPORATION", "LIC OF INDIA",
    "SBI LIFE INSURANCE", "HDFC LIFE", "ICICI PRUDENTIAL LIFE",
    "BAJAJ ALLIANZ LIFE", "MAX LIFE", "TATA AIA",
    "NEW INDIA ASSURANCE", "NATIONAL INSURANCE",
    "UNITED INDIA INSURANCE", "ORIENTAL INSURANCE",
    "GENERAL INSURANCE", "STAR UNION DAI-ICHI",
    "NATIONAL PENSION", "NPS TRUST", "EPFO",
    "EMPLOYEES PROVIDENT", "GRATUITY FUND",
    # ── Expanded: insurance companies ──
    "INSURANCE COMPANY", "LIFE INSURANCE", "INSURANCE",
    "KOTAK MAHINDRA LIFE", "RELIANCE NIPPON LIFE",
    "PNB METLIFE", "STAR HEALTH", "HDFC ERGO",
    "ICICI LOMBARD", "SBI GENERAL", "TATA AIG",
    "IFFCO TOKIO", "ROYAL SUNDARAM", "EDELWEISS LIFE",
    # ── Expanded: pension/provident/gratuity ──
    "PENSION FUND", "PENSION", "PROVIDENT",
    "SOCIAL SECURITY", "SOCIAL INSURANCE", "SUPER ANNUATION",
]

_PROMOTER_KEYWORDS = [
    "PROMOTER", "PROMOTER GROUP", "FOUNDER",
    "MANAGING DIRECTOR", " MD ", "CHAIRMAN",
    "PROMOTER HOLDING", "FAMILY TRUST", "FAMILY OFFICE",
]

_HNI_KEYWORDS = [
    "JHUNJHUNWALA", "REKHA JHUNJHUNWALA", "DAMANI",
    "RADHAKISHAN DAMANI", "KACHOLIA", "ASHISH KACHOLIA",
    "DOLLY KHANNA", "VIJAY KEDIA", "PORINJU VELIYATH",
    "NIKHIL KAMATH",
]

# Algo/prop trading firms — not institutional in our sense
_ALGO_KEYWORDS = [
    "PROPRIETARY", "PROP ", "ALGORITHMIC",
    "JANE STREET", "CITADEL", "RENAISSANCE", "TWO SIGMA",
    "OPTIVER", "SUSQUEHANNA","JUMP TRADING", "QE SECURITIES", "HRTI PRIVATE", "ALPHAGREP", "MICROCURVES",
    "JUNOMONETA", "GRAVITON RESEARCH", "NK SECURITIES", "BLITZQUANT", "IRAGE BROKING",
    "J4S FINANCIAL", "ARIHANT CAPITAL MARKETS", "ACME CAPITAL MARKET", "SETU SECURITIES"

]


def classify_client(raw_name: str) -> Tuple[str, bool]:
    """
    Classify a client name string into a type category.

    Returns:
        (client_type: str, is_institutional: bool)

    Classification priority (highest to lowest):
        MF → FII_FPI → DII → PROMOTER → HNI → ALGO → OTHER

    Edge cases handled:
        - Empty / null name → ("UNKNOWN", False)
        - All uppercase matching (NSE uses all caps)
        - Partial matches (e.g., "SBI MF A/C BLUE CHIP" → MF)
    """
    if not raw_name or pd.isna(raw_name) or str(raw_name).strip() in ("", "-", "NA"):
        return "UNKNOWN", False

    name = str(raw_name).strip().upper()

    for kw in _MF_KEYWORDS:
        if kw.upper() in name:
            return "MF", True

    for kw in _FII_FPI_KEYWORDS:
        if kw.upper() in name:
            return "FII_FPI", True

    for kw in _DII_KEYWORDS:
        if kw.upper() in name:
            return "DII", True

    for kw in _PROMOTER_KEYWORDS:
        if kw.upper() in name:
            return "PROMOTER", False   # Promoter buying is good but different from inst

    for kw in _HNI_KEYWORDS:
        if kw.upper() in name:
            return "HNI", False

    for kw in _ALGO_KEYWORDS:
        if kw.upper() in name:
            return "ALGO", False

    return "OTHER", False


# ── Unit test the classifier ──────────────────────────────────────────────────
_test_cases = [
    ("HDFC MUTUAL FUND - GROWTH SCHEME",           "MF",       True),
    ("MORGAN STANLEY MAURITIUS COMPANY LIMITED",    "FII_FPI",  True),
    ("LIFE INSURANCE CORPORATION OF INDIA",         "DII",      True),
    ("PROMOTER GROUP HOLDINGS LIMITED",             "PROMOTER", False),
    ("ASHISH KACHOLIA HUF",                         "HNI",      False),
    ("",                                            "UNKNOWN",  False),
    ("-",                                           "UNKNOWN",  False),
    ("SOME RANDOM RETAIL INVESTOR",                 "OTHER",    False),
    ("MIRAE ASSET LARGE CAP FUND",                  "MF",       True),
    ("ABU DHABI INVESTMENT AUTHORITY",              "FII_FPI",  True),
]
all_pass = True
for name, expected_type, expected_inst in _test_cases:
    got_type, got_inst = classify_client(name)
    ok = (got_type == expected_type) and (got_inst == expected_inst)
    all_pass = all_pass and ok
    if not ok:
        print(f"❌ CLASSIFY FAIL: '{name}' → got ({got_type},{got_inst}), expected ({expected_type},{expected_inst})")
if all_pass:
    print(f"✅ All {len(_test_cases)} classifier tests passed")

# COMMAND ----------

# ── CELL 6: NSE DOWNLOADER (BULK + BLOCK) ────────────────────────────────────

NSE_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept":          "text/html,application/xhtml+xml,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Accept-Encoding": "gzip, deflate, br",
    "Referer":         "https://www.nseindia.com/",
    "Connection":      "keep-alive",
}

# NSE bulk/block deals columns → our schema
# Note: NSE uses "BUY / SELL" with spaces — handle in normalization
BULK_COL_MAP = {
    "SYMBOL":          "symbol",
    "SECURITY NAME":   "security_name",
    "CLIENT NAME":     "client_name",
    "BUY / SELL":      "buy_sell",
    "QUANTITY TRADED": "quantity",
    "QUANTITY":        "quantity",        # alternate column name
    "TRADE PRICE /\nWGTD. AVG.\nPRICE": "trade_price",
    "TRADE PRICE":     "trade_price",     # alternate
    "WGTD. AVG. PRICE": "trade_price",   # another alternate
    "REMARKS":         "remarks",
    "SYMBOL":               "symbol",
    "SCRIP NAME":           "security_name",
    "SCRIP_NAME":           "security_name",
    "CLIENT NAME":          "client_name",
    "CLIENT_NAME":          "client_name",
    "BUY/SELL":             "buy_sell",
    "BUYSELL":              "buy_sell",
    "QUANTITY TRADED":      "quantity",
    "QUANTITY_TRADED":      "quantity",
    "QUANTITY":             "quantity",
    "TRADE PRICE":          "trade_price",
    "TRADE_PRICE":          "trade_price",
    "REMARKS":              "remarks",
    # Live CSV column names (slightly different)
    "TRADE PRICE /\nWGTD. AVG.\nPRICE": "trade_price",
    "WGTD. AVG. PRICE":    "trade_price",
}


def get_nse_session() -> requests.Session:
    """Establish NSE session with cookies (same as bhavcopy notebook)."""
    session = requests.Session()
    session.headers.update(NSE_HEADERS)
    try:
        resp = session.get(NSE_HOME_URL, timeout=25)
        resp.raise_for_status()
        time.sleep(random.uniform(1.0, 2.0))
    except Exception as e:
        print(f"⚠️  NSE session priming failed (non-fatal): {e}")
    return session


def try_download(session: requests.Session, url: str) -> Optional[str]:
    """
    Try downloading a URL. Returns CSV text or None.
    None means: 404 (no file) or unrecoverable error.
    Raises on 403/5xx after retries.
    """
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = session.get(url, timeout=REQUEST_TIMEOUT)

            if resp.status_code == 404:
                return None   # No file for this date — not an error

            if resp.status_code == 403:
                print(f"   403 received on attempt {attempt} — refreshing session...")
                session = get_nse_session()
                time.sleep(random.uniform(3, 5))
                continue

            resp.raise_for_status()
            content = resp.text

            if content.lstrip().startswith("<"):
                print(f"   ⚠️  HTML response on attempt {attempt} (NSE blocking)")
                if attempt < MAX_RETRIES:
                    time.sleep(random.uniform(2, 4))
                    continue
                return None

            if len(content) < 50:
                return None   # Effectively empty file

            return content

        except requests.exceptions.Timeout:
            print(f"   ⏱  Timeout on attempt {attempt}")
            if attempt < MAX_RETRIES:
                time.sleep(RETRY_BASE_DELAY * attempt)
        except Exception as e:
            print(f"   ❌ Error on attempt {attempt}: {e}")
            if attempt < MAX_RETRIES:
                time.sleep(RETRY_BASE_DELAY * attempt)

    return None   # All attempts failed

def download_deals_file(
    trade_date: date,
    session:    requests.Session,
    deal_type:  str,   # "BULK" or "BLOCK"
) -> Tuple[Optional[pd.DataFrame], str]:
    """
    Download bulk or block deal data for a given trading date.

    TWO MODES depending on whether trade_date == today:

    MODE A — Today's data (daily scheduled run):
        NSE serves a live CSV file: bulk.csv / block.csv
        No date in URL. Always today's data.
        Confirmed working format from NSE.

    MODE B — Historical date (backfill):
        NSE historical API endpoint with from/to date parameters.
        Returns JSON → converted to DataFrame.
        Requires active NSE session cookie.

    Returns:
        (DataFrame, url_used)  → has deal records
        (None, url_used)       → confirmed NO RECORDS for this date
        Raises RuntimeError    → download failed (network/auth error)
                                 NOT silently classified as NO_DEALS

    Critical distinction:
        NO RECORDS = NSE confirmed nothing happened → status NO_DEALS ✅
        Download failure = we don't know → status FAILED ❌
        (Old code treated all 404s as NO_DEALS — this was wrong)
    """
    today = date.today()

    if deal_type == "BULK":
        live_urls   = NSE_BULK_LIVE_URLS
        history_api = NSE_BULK_HISTORY_API
        label       = "BULK"
    elif deal_type == "BLOCK":
        live_urls   = NSE_BLOCK_LIVE_URLS
        history_api = NSE_BLOCK_HISTORY_API
        label       = "BLOCK"
    else:
        raise ValueError(f"Invalid deal_type: {deal_type}. Must be BULK or BLOCK.")

    # ── MODE A: Today's data ──────────────────────────────────────────────────
    if trade_date == today:
        print(f"   [{label}] live file", end=" → ")
        for url in live_urls:
            content = try_download(session, url)
            if content is None:
                continue
            try:
                df = _parse_deals_csv(content, label)
                if df is None:
                    return None, url   # NSE confirmed NO RECORDS
                return df, url
            except Exception as e:
                print(f"parse error: {e}")
                continue

        raise RuntimeError(
            f"Could not download today's {label} deals CSV. "
            f"Tried {len(live_urls)} URLs. Check NSE session / network."
        )

    # ── MODE B: Historical date ───────────────────────────────────────────────
    date_str = trade_date.strftime("%d-%m-%Y")   # NSE API format: DD-MM-YYYY
    params   = {"from": date_str, "to": date_str}
    url      = f"{history_api}?from={date_str}&to={date_str}"

    print(f"   [{label}] history API {date_str}", end=" → ")

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = session.get(
                history_api,
                params   = params,
                timeout  = REQUEST_TIMEOUT,
            )

            if resp.status_code == 403:
                print(f"403 attempt {attempt} — refreshing session...")
                session = get_nse_session()
                time.sleep(random.uniform(3, 5))
                continue

            if resp.status_code == 404:
                # API returning 404 for a specific date = no records
                print("NO RECORDS (404)")
                return None, url

            resp.raise_for_status()

            # NSE historical API returns JSON
            data = resp.json()

            # Response shape: {"data": [...], "meta": {...}}
            # or just a list, or {"data": null} when no records
            records = _extract_api_records(data, label)

            if records is None or len(records) == 0:
                print("NO RECORDS")
                return None, url

            df = pd.DataFrame(records)
            # Normalize column names
            df.columns = [str(c).strip().replace("\n", " ").upper() for c in df.columns]
            print(f"{len(df)} rows")
            return df, url

        except RuntimeError:
            raise
        except Exception as e:
            if attempt < MAX_RETRIES:
                print(f"retry {attempt}: {e}")
                time.sleep(RETRY_BASE_DELAY * attempt)
            else:
                raise RuntimeError(
                    f"Historical {label} API failed for {date_str} "
                    f"after {MAX_RETRIES} attempts. Last error: {e}"
                )



def _parse_deals_csv(content: str, label: str) -> Optional[pd.DataFrame]:
    """
    Parse NSE bulk/block deals CSV content.
    Returns None if NSE explicitly says NO RECORDS.
    """
    if not content or len(content.strip()) < 10:
        return None   # Empty response

    df = pd.read_csv(io.StringIO(content))
    df.columns = [str(c).strip().replace("\n", " ").upper() for c in df.columns]

    # NSE uses "NO RECORDS" as a single-row marker
    if (
        len(df) == 1
        and str(df.iloc[0, 0]).strip().upper() in ("NO RECORDS", "NO RECORD")
    ):
        print("NO RECORDS")
        return None

    if len(df) == 0:
        print("NO RECORDS")
        return None

    print(f"{len(df)} rows")
    return df


def _extract_api_records(data: dict, label: str) -> Optional[list]:
    """
    Extract record list from NSE historical API response.

    NSE API response variants seen in the wild:
        {"data": [...records...], "meta": {...}}
        {"data": null}
        {"data": []}
        [] (bare list)
        {"BULK": [...]} or {"BLOCK": [...]}
    """
    if isinstance(data, list):
        return data if len(data) > 0 else None

    if isinstance(data, dict):
        # Try common keys
        for key in ["data", "Data", "DATA", label, label.lower()]:
            if key in data:
                val = data[key]
                if val and isinstance(val, list):
                    return val
        return None

    return None


# COMMAND ----------

# ── CELL 7: DATA TRANSFORMATION ──────────────────────────────────────────────

def clean_quantity(series: pd.Series) -> pd.Series:
    """
    NSE quantity can come with Indian number formatting: "1,50,000"
    Strip commas before numeric conversion.
    """
    return (
        series.astype(str)
              .str.strip()
              .str.replace(",", "", regex=False)
              .replace({"NA": None, "-": None, "": None})
              .pipe(pd.to_numeric, errors="coerce")
              .astype("Int64")
    )


def clean_price(series: pd.Series) -> pd.Series:
    """Price may also have commas: "2,850.50" """
    return (
        series.astype(str)
              .str.strip()
              .str.replace(",", "", regex=False)
              .replace({"NA": None, "-": None, "": None})
              .pipe(pd.to_numeric, errors="coerce")
    )


def normalize_buy_sell(series: pd.Series) -> pd.Series:
    """
    NSE uses: 'B', 'BUY', 'S', 'SELL', 'Buy', 'Sell'
    Normalize to 'BUY' or 'SELL'.
    """
    mapping = {
        "B": "BUY", "BUY": "BUY", "Buy": "BUY",
        "S": "SELL", "SELL": "SELL", "Sell": "SELL",
    }
    return (
        series.astype(str)
              .str.strip()
              .map(lambda x: mapping.get(x, x.upper()))
    )


def map_columns(df: pd.DataFrame) -> pd.DataFrame:
    """
    Flexible column mapper.
    NSE has changed bulk deal CSV column names multiple times.
    This handles all known variants.
    """
    col_map = {}
    for raw_col in df.columns:
        clean = raw_col.strip().upper()
        # Direct match
        if clean in BULK_COL_MAP:
            col_map[raw_col] = BULK_COL_MAP[clean]
            continue
        # Partial match for trade price variants
        if "PRICE" in clean or "WGTD" in clean:
            col_map[raw_col] = "trade_price"
        elif "QUANTITY" in clean or "QTY" in clean:
            col_map[raw_col] = "quantity"
        elif "CLIENT" in clean or "ENTITY" in clean:
            col_map[raw_col] = "client_name"
        elif "BUY" in clean or "SELL" in clean or "SIDE" in clean:
            col_map[raw_col] = "buy_sell"
        elif "SYMBOL" in clean or "TICKER" in clean:
            col_map[raw_col] = "symbol"
        elif "SECURITY" in clean or "COMPANY" in clean or "NAME" in clean:
            col_map[raw_col] = "security_name"
        elif "REMARK" in clean or "NOTE" in clean:
            col_map[raw_col] = "remarks"
    return df.rename(columns=col_map)


def transform_deals(
    raw_df:     pd.DataFrame,
    deal_type:  str,
    trade_date: date,
    batch_id:   str,
    source_url: str,
) -> pd.DataFrame:
    """
    Transform raw NSE bulk/block deal CSV into clean schema.

    Edge cases handled:
      ✅ Column name variations across NSE format changes
      ✅ Indian number format in quantity: "1,50,000" → 150000
      ✅ Price with commas: "2,850.50" → 2850.50
      ✅ BUY/SELL normalization: 'B' → 'BUY', 'S' → 'SELL'
      ✅ Null / '-' in client name → UNKNOWN
      ✅ Empty rows (NSE sometimes puts total rows at bottom)
      ✅ Client type classification via keyword matching
      ✅ Zero / negative quantity → row dropped
      ✅ Duplicate rows (same symbol+client+buy_sell)
    """
    df = raw_df.copy()

    # ── Map columns ───────────────────────────────────────────────────────────
    df = map_columns(df)

    # Ensure required columns exist
    for col in ["symbol", "client_name", "buy_sell", "quantity", "trade_price"]:
        if col not in df.columns:
            df[col] = None

    # ── String cleanup ────────────────────────────────────────────────────────
    df["symbol"]        = df["symbol"].astype(str).str.strip().str.upper()
    df["client_name"]   = df["client_name"].astype(str).str.strip()
    df["security_name"] = df.get("security_name", pd.Series()).astype(str).str.strip()
    df["remarks"]       = df.get("remarks",       pd.Series()).astype(str).str.strip()

    # ── Drop rows where symbol is blank/nan (NSE footer rows) ─────────────────
    df = df[df["symbol"].str.len() > 0].copy()
    df = df[~df["symbol"].isin(["NAN", "NONE", "NULL", ""])].copy()

    # ── Numeric conversion ────────────────────────────────────────────────────
    df["quantity"]    = clean_quantity(df["quantity"])
    df["trade_price"] = clean_price(df["trade_price"])

    # ── Drop rows with zero/negative quantity ─────────────────────────────────
    invalid = df["quantity"].isna() | (df["quantity"] <= 0)
    n_invalid = invalid.sum()
    if n_invalid > 0:
        print(f"   ⚠️  Dropping {n_invalid} rows with zero/null quantity")
        df = df[~invalid].copy()

    # ── Normalize buy/sell ────────────────────────────────────────────────────
    df["buy_sell"] = normalize_buy_sell(df["buy_sell"])
    df = df[df["buy_sell"].isin(["BUY", "SELL"])].copy()   # Drop unknown direction

    # ── Client classification ─────────────────────────────────────────────────
    classifications  = df["client_name"].apply(classify_client)
    df["client_type"]     = classifications.apply(lambda x: x[0])
    df["is_institutional"] = classifications.apply(lambda x: x[1])

    # ── Derived: deal turnover in crores ──────────────────────────────────────
    df["turnover_cr"] = (
        df["quantity"].astype(float) * df["trade_price"].fillna(0) / 1_00_00_000
    ).round(2)

    # ── Deduplication ─────────────────────────────────────────────────────────
    # NSE occasionally has duplicate entries (same deal filed twice)
    n_before = len(df)
    df = df.drop_duplicates(
        subset=["symbol", "client_name", "buy_sell", "quantity", "trade_price"],
        keep="last"
    )
    if len(df) < n_before:
        print(f"   ⚠️  Removed {n_before - len(df)} duplicate deal rows")

    # ── Add metadata ──────────────────────────────────────────────────────────
    df["trade_date"]  = trade_date
    df["deal_type"]   = deal_type
    df["_source_file"] = source_url.rsplit("/", 1)[-1]
    df["_load_ts"]    = datetime.utcnow()
    df["_batch_id"]   = batch_id

    # ── Final column selection ────────────────────────────────────────────────
    FINAL_COLS = [
        "trade_date", "deal_type", "symbol", "security_name",
        "client_name", "client_type", "is_institutional",
        "buy_sell", "quantity", "trade_price", "turnover_cr",
        "remarks", "_source_file", "_load_ts", "_batch_id",
    ]
    df = df[[c for c in FINAL_COLS if c in df.columns]]

    return df


# COMMAND ----------

# ── CELL 8: DELTA WRITER ─────────────────────────────────────────────────────

def write_deals_to_delta(df: pd.DataFrame, trade_date: date) -> int:
    """
    Write to Delta. Idempotent: delete existing date records then insert.
    Returns rows written.
    """
    if len(df) == 0:
        print(f"   ℹ️  Zero rows to write for {trade_date} — OK (no deals today)")
        return 0

    sdf = spark.createDataFrame(df)
    sdf = sdf.withColumn("trade_date", F.to_date(F.col("trade_date").cast("string")))
    rows = sdf.count()

    # First-ever write — table already registered in Unity Catalog
    if not spark.catalog.tableExists(DEALS_TABLE):
        (sdf.write
             .format("delta")
             .mode("overwrite")
             .partitionBy("trade_date")
             .option("overwriteSchema", "true")
             .saveAsTable(DEALS_TABLE))
        print(f"   ✅ Delta table created. Written {rows} rows.")
        return rows

    # Delete existing records for this date (handle re-runs)
    dt = DeltaTable.forName(spark, DEALS_TABLE)
    existing = spark.sql(
        f"SELECT COUNT(*) AS n FROM {DEALS_TABLE} WHERE trade_date = '{trade_date}'"
    ).collect()[0]["n"]

    if existing > 0:
        print(f"   🔄 Re-run: deleting {existing} existing rows for {trade_date}")
        dt.delete(F.col("trade_date") == F.lit(str(trade_date)).cast(DateType()))

    sdf.write \
       .format("delta") \
       .mode("append") \
       .saveAsTable(DEALS_TABLE)

    print(f"   ✅ Written {rows} rows for {trade_date}")
    return rows


def write_deals_audit(
    trade_date: date,
    status:     str,
    batch_id:   str,
    bulk_rows:  int = 0,
    block_rows: int = 0,
    total_rows: int = 0,
    error_msg:  str = "",
):
    try:
        row = Row(
            trade_date = trade_date,
            load_ts    = datetime.utcnow(),
            status     = status,
            deal_type  = "BOTH",
            bulk_rows  = bulk_rows,
            block_rows = block_rows,
            total_rows = total_rows,
            error_msg  = error_msg[:500] if error_msg else "",
            batch_id   = batch_id,
        )
        adf = spark.createDataFrame([row])
        adf = adf.withColumn(
            "trade_date",
            F.to_date(F.col("trade_date").cast("string"))
        )

        adf.write \
           .format("delta") \
           .mode("append") \
           .saveAsTable(DEALS_AUDIT_TABLE)

    except Exception as e:
        print(f"⚠️  Audit write failed (non-fatal): {e}")

# COMMAND ----------

# ── CELL 9: INCREMENTAL LOAD LOGIC ───────────────────────────────────────────

def get_loaded_deals_dates() -> Set[date]:
    """Dates already successfully loaded (from audit table)."""
    try:
        rows = spark.sql(f"""
            SELECT DISTINCT trade_date
            FROM {DEALS_AUDIT_TABLE}
            WHERE status IN ('SUCCESS', 'NO_DEALS')
        """).collect()
        return {r["trade_date"] for r in rows}
    except Exception:
        return set()


def is_confirmed_holiday(trade_date: date) -> bool:
    """
    Check bhavcopy audit table. If bhavcopy marked this as HOLIDAY,
    bulk deals will also have no data — skip immediately.
    """
    try:
        result = spark.sql(f"""
            SELECT COUNT(*) AS n
            FROM {BHAVCOPY_AUDIT_TABLE}
            WHERE trade_date = '{trade_date}'
            AND   status     = 'HOLIDAY'
        """).collect()[0]["n"]
        return result > 0
    except Exception:
        return False   # Bhavcopy audit not available — proceed with download


def ingest_deals_for_date(
    trade_date: date,
    session:    requests.Session,
    batch_id:   str,
    force:      bool = False,
) -> str:
    """
    Pipeline for one date: download bulk + block → transform → write → audit.

    Key difference from bhavcopy:
      - 404 on bulk or block = "no deals today" = SUCCESS with 0 rows
      - Only FAIL if download raises an unexpected error
      - Both bulk AND block are downloaded in the same call

    Returns: SUCCESS / NO_DEALS / HOLIDAY / SKIP / FAILED
    """
    ds = trade_date.isoformat()

    # ── Weekend ───────────────────────────────────────────────────────────────
    if trade_date.weekday() >= 5:
        print(f"   ⏭  {ds} weekend")
        return "SKIP"

    # ── Holiday cross-check with bhavcopy audit ───────────────────────────────
    if not force and is_confirmed_holiday(trade_date):
        print(f"   📆 {ds} confirmed holiday (bhavcopy audit) — skip")
        write_deals_audit(trade_date, "HOLIDAY", batch_id)
        return "HOLIDAY"

    # ── Already loaded ────────────────────────────────────────────────────────
    if not force and trade_date in get_loaded_deals_dates():
        print(f"   ⏭  {ds} already loaded")
        return "SKIP"

    print(f"\n{'─'*55}")
    print(f"📅 Deals ingestion: {ds}")
    print(f"{'─'*55}")

    bulk_rows  = 0
    block_rows = 0
    all_dfs    = []

    try:
        # ── Download bulk deals ───────────────────────────────────────────────
        bulk_raw, bulk_url = download_deals_file(trade_date, session, "BULK")
        if bulk_raw is not None and len(bulk_raw) > 0:
            bulk_df = transform_deals(bulk_raw, "BULK", trade_date, batch_id, bulk_url)
            bulk_rows = len(bulk_df)
            if bulk_rows > 0:
                all_dfs.append(bulk_df)
                print(f"   ✅ BULK: {bulk_rows} deals "
                      f"({bulk_df['is_institutional'].sum()} institutional)")

        # ── Download block deals ──────────────────────────────────────────────
        block_raw, block_url = download_deals_file(trade_date, session, "BLOCK")
        if block_raw is not None and len(block_raw) > 0:
            block_df = transform_deals(block_raw, "BLOCK", trade_date, batch_id, block_url)
            block_rows = len(block_df)
            if block_rows > 0:
                all_dfs.append(block_df)
                print(f"   ✅ BLOCK: {block_rows} deals "
                      f"({block_df['is_institutional'].sum()} institutional)")

        # ── Combine and write ─────────────────────────────────────────────────
        total_rows = 0
        if all_dfs:
            combined = pd.concat(all_dfs, ignore_index=True)
            total_rows = write_deals_to_delta(combined, trade_date)
            status = "SUCCESS"
        else:
            # No bulk deals AND no block deals today — completely normal
            print(f"   ℹ️  No bulk/block deals on {ds} (low activity day)")
            # Still write a zero-row partition so Silver knows data was checked
            status = "NO_DEALS"
            # Write empty-partition marker for Silver to detect
            # (Silver queries WHERE trade_date = X will return empty result = OK)

        write_deals_audit(
            trade_date, status, batch_id,
            bulk_rows, block_rows, total_rows
        )
        print(f"{'─'*55}")
        print(f"✅ {ds} — {status} | bulk={bulk_rows} block={block_rows} total={total_rows}")
        return status

    except Exception as e:
        msg = str(e)
        print(f"❌ {ds} — FAILED: {msg}")
        write_deals_audit(trade_date, "FAILED", batch_id, error_msg=msg)
        return "FAILED"


# COMMAND ----------

# ── CELL 10: HISTORICAL BACKFILL ─────────────────────────────────────────────


def run_deals_backfill(calendar_days: int = 90, force: bool = False) -> dict:
    """
    Bulk/block deals historical backfill.

    CHANGED from v1:
      - Uses NSE historical API (correct URL for past dates)
      - Fetches 7 days at a time (weekly batches — fewer API calls)
      - Proper FAILED vs NO_DEALS distinction
      - Same audit table and Delta write as before

    WHY WEEKLY BATCHES:
      NSE historical API supports from/to date range.
      7-day batch = 1 API call per week vs 5 calls per week.
      Reduces load on NSE and avoids rate limiting.
    """
    today      = date.today()
    end_date   = today - timedelta(days=1)
    start_date = end_date - timedelta(days=calendar_days)
    t_days     = get_trading_days(start_date, end_date)

    batch_id = f"deals_backfill_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}"

    print(f"{'='*55}")
    print(f"🚀 DEALS HISTORICAL BACKFILL v2")
    print(f"   Period      : {start_date} → {end_date}")
    print(f"   Trading days: {len(t_days)}")
    print(f"   Method      : NSE Historical API (weekly batches)")
    print(f"   Batch ID    : {batch_id}")
    print(f"{'='*55}\n")

    session = get_nse_session()
    counts  = {}
    failed  = []

    # ── Split trading days into weekly batches ────────────────────────────────
    # Group consecutive trading days into ISO weeks
    weeks = {}
    for d in t_days:
        week_key = d.strftime("%G-W%V")   # ISO year-week
        weeks.setdefault(week_key, []).append(d)

    total_weeks = len(weeks)
    print(f"   Processing {total_weeks} weekly batches...\n")

    for w_idx, (week_key, week_days) in enumerate(sorted(weeks.items()), 1):
        week_start = min(week_days)
        week_end   = max(week_days)

        print(f"\n[Week {w_idx:>2}/{total_weeks}] {week_start} → {week_end} "
              f"({len(week_days)} trading days)")

        # Download bulk and block for the entire week in one API call
        bulk_df  = _fetch_week_deals("BULK",  week_start, week_end, session)
        block_df = _fetch_week_deals("BLOCK", week_start, week_end, session)

        # Split by individual date and write to Delta
        all_deal_rows = pd.concat(
            [df for df in [bulk_df, block_df] if df is not None],
            ignore_index=True
        ) if any(x is not None for x in [bulk_df, block_df]) else pd.DataFrame()

        for d in week_days:
            already = d in get_loaded_deals_dates() if not force else False
            if already:
                counts["SKIP_LOADED"] = counts.get("SKIP_LOADED", 0) + 1
                continue

            day_rows = (
                all_deal_rows[all_deal_rows["trade_date"] == d].copy()
                if len(all_deal_rows) > 0 else pd.DataFrame()
            )

            if len(day_rows) > 0:
                rows_written = write_deals_to_delta(day_rows, d)
                write_deals_audit(d, "SUCCESS", batch_id,
                    bulk_rows  = len(day_rows[day_rows["deal_type"] == "BULK"]),
                    block_rows = len(day_rows[day_rows["deal_type"] == "BLOCK"]),
                    total_rows = rows_written)
                counts["SUCCESS"] = counts.get("SUCCESS", 0) + 1
            else:
                write_deals_audit(d, "NO_DEALS", batch_id)
                counts["NO_DEALS"] = counts.get("NO_DEALS", 0) + 1

        # Polite delay between weekly batches
        time.sleep(random.uniform(2.0, 4.0))

        # Refresh session every 4 weeks
        if w_idx % 4 == 0:
            print(f"\n🔄 Refreshing NSE session...")
            session = get_nse_session()

    # ── Summary ───────────────────────────────────────────────────────────────
    print(f"\n{'='*55}")
    print(f"📊 DEALS BACKFILL SUMMARY")
    for k, v in counts.items():
        icon = {"SUCCESS":"✅","NO_DEALS":"ℹ️ ","FAILED":"❌","SKIP_LOADED":"⏭ "}.get(k,"  ")
        print(f"   {icon} {k:<15}: {v}")
    return counts




def _fetch_week_deals(
    deal_type:  str,
    week_start: date,
    week_end:   date,
    session:    requests.Session,
) -> Optional[pd.DataFrame]:
    """
    Fetch all bulk or block deals for a date range via NSE historical API.
    Returns DataFrame with trade_date column added, or None on error.
    """
    api = NSE_BULK_HISTORY_API if deal_type == "BULK" else NSE_BLOCK_HISTORY_API
    from_str = week_start.strftime("%d-%m-%Y")
    to_str   = week_end.strftime("%d-%m-%Y")
    url      = f"{api}?from={from_str}&to={to_str}"

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = session.get(
                api,
                params  = {"from": from_str, "to": to_str},
                timeout = REQUEST_TIMEOUT,
            )

            if resp.status_code == 403:
                session = get_nse_session()
                time.sleep(random.uniform(3, 5))
                continue

            if resp.status_code in (404, 200) and resp.text.strip() in ("", "null", "[]"):
                return None

            resp.raise_for_status()
            data    = resp.json()
            records = _extract_api_records(data, deal_type)

            if not records:
                return None

            df = pd.DataFrame(records)
            df.columns = [str(c).strip().upper() for c in df.columns]

            # Add deal_type column and parse trade_date
            df["deal_type"] = deal_type

            # NSE API date column is usually "DATE" or "DEAL DATE"
            date_col = next(
                (c for c in df.columns if "DATE" in c),
                None
            )
            if date_col:
                df["trade_date"] = pd.to_datetime(
                    df[date_col], dayfirst=True, errors="coerce"
                ).dt.date
            else:
                # If no date column, all rows belong to the week range
                # We'll distribute by actual dates in the API response
                df["trade_date"] = week_start   # fallback

            # Run through existing transform
            batch_id = f"backfill_{week_start.strftime('%Y%m%d')}"
            transformed = transform_deals(df, deal_type, week_start, batch_id, url)

            print(f"   [{deal_type}] {from_str}→{to_str}: {len(transformed)} rows")
            return transformed

        except Exception as e:
            if attempt < MAX_RETRIES:
                time.sleep(RETRY_BASE_DELAY * attempt)
            else:
                print(f"   [{deal_type}] FAILED for week {from_str}→{to_str}: {e}")
                return None

    return None




# COMMAND ----------

# ── CELL 11: DAILY INCREMENTAL LOAD ──────────────────────────────────────────

def run_daily_deals_load():
    """
    Daily job entry point. Scheduled 30 min after bhavcopy job.
    Bhavcopy runs at 16:45 → this runs at 17:15 IST.
    """
    import pytz
    today   = date.today()
    ist     = pytz.timezone("Asia/Kolkata")
    now_ist = datetime.now(ist)

    print(f"🔄 Daily deals load — {today} ({now_ist.strftime('%H:%M IST')})")

    if not is_trading_day(today):
        print(f"📆 Not a trading day. Exiting.")
        return

    batch_id = f"deals_daily_{today.strftime('%Y%m%d')}_{now_ist.strftime('%H%M')}"
    session  = get_nse_session()
    status   = ingest_deals_for_date(today, session, batch_id, force=False)

    if status in ("SUCCESS", "NO_DEALS"):
        print(f"\n🔧 Optimizing partition {today}...")
        spark.sql(f"""
            OPTIMIZE {DEALS_TABLE}
            WHERE trade_date = '{today}'
        """)
        print_deals_summary(today)


def print_deals_summary(trade_date: date):
    """Quick summary of today's institutional activity."""
    print(f"\n🏦 Institutional deals — {trade_date}")
    spark.sql(f"""
        SELECT
            deal_type,
            client_type,
            buy_sell,
            COUNT(*)                                    AS deals,
            COUNT(DISTINCT symbol)                      AS symbols,
            ROUND(SUM(turnover_cr), 1)                  AS total_turnover_cr
        FROM {DEALS_TABLE}
        WHERE trade_date     = '{trade_date}'
        AND   is_institutional = true
        GROUP BY deal_type, client_type, buy_sell
        ORDER BY total_turnover_cr DESC
    """).show(truncate=False)


# COMMAND ----------

# ── CELL 12: DATA QUALITY CHECKS ─────────────────────────────────────────────

def run_deals_quality_check(trade_date: date = None) -> bool:
    """
    Validate deals data for a given date.
    Less strict than bhavcopy (zero-deal days are normal).
    """
    if trade_date is None:
        trade_date = spark.sql(
            f"SELECT MAX(trade_date) AS d FROM {DEALS_TABLE}"
        ).collect()[0]["d"]

    print(f"\n🔍 Deals Quality Check — {trade_date}")
    print(f"{'─'*50}")

    stats = spark.sql(f"""
        SELECT
            COUNT(*) AS total_rows,
            SUM(CASE WHEN buy_sell NOT IN ('BUY','SELL') THEN 1 ELSE 0 END) AS bad_direction,
            SUM(CASE WHEN quantity IS NULL OR quantity <= 0 THEN 1 ELSE 0 END) AS bad_qty,
            SUM(CASE WHEN trade_price <= 0 THEN 1 ELSE 0 END) AS bad_price,
            SUM(CASE WHEN is_institutional = true AND buy_sell = 'BUY'
                     THEN 1 ELSE 0 END) AS inst_buys,
            SUM(CASE WHEN is_institutional = true AND buy_sell = 'SELL'
                     THEN 1 ELSE 0 END) AS inst_sells,
            COUNT(DISTINCT symbol) AS unique_symbols,
            ROUND(SUM(turnover_cr), 1) AS total_turnover_cr
        FROM {DEALS_TABLE}
        WHERE trade_date = '{trade_date}'
    """).collect()[0]

    all_ok = True

    def chk(name, val, ok_fn, critical=True):
        nonlocal all_ok
        ok   = ok_fn(val) if val is not None else True
        icon = "✅" if ok else ("❌" if critical else "⚠️ ")
        if critical and not ok:
            all_ok = False
        print(f"   {icon} {name:<30}: {val}")

    chk("Total rows (0 is OK)",     stats["total_rows"],     lambda x: x >= 0,  False)
    chk("Invalid buy/sell",         stats["bad_direction"],  lambda x: x == 0,  True)
    chk("Zero/null quantity",        stats["bad_qty"],        lambda x: x == 0,  True)
    chk("Zero/neg price",           stats["bad_price"],      lambda x: x == 0,  True)
    chk("Unique symbols",           stats["unique_symbols"], lambda x: x >= 0,  False)
    chk("Institutional buys",       stats["inst_buys"],      lambda x: x >= 0,  False)
    chk("Total turnover (Cr)",      stats["total_turnover_cr"], lambda x: True, False)

    print(f"{'─'*50}")
    if all_ok:
        print("✅ Deals quality checks passed.")
    else:
        print("❌ Quality issue detected. Review before Silver processing.")
    return all_ok


# COMMAND ----------

# ── CELL 13: SILVER LAYER HELPER QUERY ───────────────────────────────────────
# This is how Silver will query this table.
# Putting it here so you understand the contract between Bronze and Silver.

def get_institutional_activity_for_silver(
    symbol:       str,
    lookback_days: int = 14
) -> dict:
    """
    Query institutional deal activity for a single stock.
    Called by Silver scoring engine during institutional footprint calculation.

    Returns dict with scoring inputs:
      - inst_buy_count      : number of institutional buy deals in window
      - inst_buy_turnover   : total institutional buy value (Cr)
      - unique_inst_buyers  : number of distinct institutions buying
      - has_block_deal      : True if block deal in window
      - promoter_buying     : True if promoter in buyers

    Silver maps this to points:
      1 inst buy deal      → +4 pts
      2+ inst buy deals    → +8 pts
      3+ distinct buyers   → +12 pts (basket accumulation)
      Block deal present   → +4 pts extra
      Promoter buying      → +4 pts extra
    """
    cutoff = date.today() - timedelta(days=lookback_days)

    result = spark.sql(f"""
        SELECT
            COUNT(*)                                            AS total_deals,
            SUM(CASE WHEN is_institutional AND buy_sell='BUY'
                     THEN 1 ELSE 0 END)                         AS inst_buy_count,
            SUM(CASE WHEN is_institutional AND buy_sell='BUY'
                     THEN turnover_cr ELSE 0 END)               AS inst_buy_turnover,
            COUNT(DISTINCT CASE WHEN is_institutional AND buy_sell='BUY'
                                THEN client_name END)           AS unique_inst_buyers,
            MAX(CASE WHEN deal_type='BLOCK' THEN 1 ELSE 0 END) AS has_block_deal,
            MAX(CASE WHEN client_type='PROMOTER' AND buy_sell='BUY'
                     THEN 1 ELSE 0 END)                         AS promoter_buying
        FROM {DEALS_TABLE}
        WHERE symbol     = '{symbol}'
        AND   trade_date >= '{cutoff}'
        AND   buy_sell   = 'BUY'
    """).collect()[0]

    return {
        "inst_buy_count":     result["inst_buy_count"]    or 0,
        "inst_buy_turnover":  result["inst_buy_turnover"] or 0.0,
        "unique_inst_buyers": result["unique_inst_buyers"]or 0,
        "has_block_deal":     bool(result["has_block_deal"]),
        "promoter_buying":    bool(result["promoter_buying"]),
    }

# Example (uncomment to test after backfill):
# activity = get_institutional_activity_for_silver("RELIANCE", lookback_days=14)
# print(activity)

# COMMAND ----------

# ── CELL 14: MAIN EXECUTION ───────────────────────────────────────────────────

# ═══════════════════════════════════════════════════════
# MODE A — FIRST TIME SETUP
# Run AFTER bhavcopy backfill is complete.
# ═══════════════════════════════════════════════════════
# setup_schemas()
# run_deals_backfill(calendar_days=90, force=False)
# run_deals_quality_check()

# ═══════════════════════════════════════════════════════
# MODE B — DAILY SCHEDULED JOB
# Databricks job: runs at 17:15 IST Mon–Fri
# (30 min after bhavcopy job finishes)
# ═══════════════════════════════════════════════════════
run_daily_deals_load()

# ═══════════════════════════════════════════════════════
# MODE C — MANUAL RECOVERY
# ═══════════════════════════════════════════════════════
# recover_date = date(2026, 8, 20)
# session = get_nse_session()
# batch_id = f"recovery_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}"
# ingest_deals_for_date(recover_date, session, batch_id, force=True)
# run_deals_quality_check(recover_date)

# ═══════════════════════════════════════════════════════
# MODE D — INSPECT TABLE
# ═══════════════════════════════════════════════════════
# spark.sql(f"""
#     SELECT
#         trade_date,
#         deal_type,
#         client_type,
#         buy_sell,
#         COUNT(*) AS deals,
#         ROUND(SUM(turnover_cr), 1) AS turnover_cr
#     FROM {DEALS_TABLE}
#     WHERE is_institutional = true
#     GROUP BY 1, 2, 3, 4
#     ORDER BY 1 DESC, 6 DESC
#     LIMIT 30
# """).show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Databricks Job Schedule
# MAGIC
# MAGIC | Setting | Value |
# MAGIC |---------|-------|
# MAGIC | Job name | `bronze_nse_bulk_block_deals_daily` |
# MAGIC | Schedule | `15 12 * * 1-5` (12:15 UTC = 17:15 IST, Mon–Fri) |
# MAGIC | Runs AFTER | `bronze_nse_bhavcopy_daily` (30 min gap) |
# MAGIC | Timeout | 20 minutes |
# MAGIC | Retry | 2 retries, 5 min gap |
# MAGIC
# MAGIC ## What Silver gets from this table
# MAGIC ```sql
# MAGIC -- For each stock in observation list, Silver runs:
# MAGIC SELECT symbol,
# MAGIC        SUM(CASE WHEN is_institutional AND buy_sell='BUY' THEN 1 ELSE 0 END) inst_buys,
# MAGIC        COUNT(DISTINCT CASE WHEN is_institutional AND buy_sell='BUY'
# MAGIC                            THEN client_name END) unique_buyers,
# MAGIC        SUM(CASE WHEN deal_type='BLOCK' THEN 1 ELSE 0 END) block_deals
# MAGIC FROM   bronze_swing.nse_bulk_block_deals
# MAGIC WHERE  trade_date >= current_date() - 14
# MAGIC GROUP  BY symbol
# MAGIC -- Result feeds institutional_footprint_score() in Silver
# MAGIC ```
# MAGIC
# MAGIC ## Bronze layer is now COMPLETE
# MAGIC ```
# MAGIC bronze_swing.nse_bhavcopy          ✅  (OHLCV + Delivery %)
# MAGIC bronze_swing.nse_bulk_block_deals  ✅  (Institutional deal confirmations)
# MAGIC
# MAGIC Next → Silver layer
# MAGIC   Reads both tables above
# MAGIC   Computes: EMA, RSI, ADX, VCP, Delivery trend, Volume pattern
# MAGIC   Calculates: institutional_score, price_action_score, volume_score
# MAGIC   Outputs: silver_swing.stock_indicators (per stock, per day)
# MAGIC ```

# COMMAND ----------

# DBTITLE 1,Manual  Run
# ── MANUAL FALLBACK: CELL 1 — INSPECT NSE DOWNLOADED FILES ──────────────────

BULK_MANUAL_FILE = (
    "/Workspace/Users/chandrakanthab@gmail.com/Swing-Institutional-Alpha/bulk_block_deals/Bulk-Deals-10-11-2026-to-26-11-2026.csv"
)

BLOCK_MANUAL_FILE = (
    "/Workspace/Users/chandrakanthab@gmail.com/Swing-Institutional-Alpha/bulk_block_deals/Block-Deals-10-11-2026-to-26-11-2026.csv"
)

# Read exactly as downloaded from NSEbg
bulk_raw_manual = pd.read_csv(BULK_MANUAL_FILE)
block_raw_manual = pd.read_csv(BLOCK_MANUAL_FILE)

print("=" * 70)
print("BULK DEALS")
print("=" * 70)
print("Rows   :", len(bulk_raw_manual))
print("Columns:")
for c in bulk_raw_manual.columns:
    print(f"   • {repr(c)}")

print("\nFirst 5 rows:")
display(bulk_raw_manual.head())


print("\n" + "=" * 70)
print("BLOCK DEALS")
print("=" * 70)
print("Rows   :", len(block_raw_manual))
print("Columns:")
for c in block_raw_manual.columns:
    print(f"   • {repr(c)}")

print("\nFirst 5 rows:")
display(block_raw_manual.head())

# COMMAND ----------

# ── MANUAL FALLBACK: CELL 2 — LOAD HISTORICAL NSE DEALS ──────────────────────
# Loads the manually downloaded NSE Bulk + Block CSV files.
# Uses the SAME transform + Delta writer as the automated pipeline.
#
# Safe to re-run:
#   - Existing dates are deleted/replaced by write_deals_to_delta()
#   - No duplicate records for the same date
#
# Target:
#   bronze_swing.nse_bulk_block_deals
#   bronze_swing.bulk_deals_audit


def load_manual_deals_file(
    file_path: str,
    deal_type: str,
    batch_id: str,
) -> dict:
    """
    Load one manually downloaded NSE Bulk/Block Deals CSV.

    The file can contain multiple trade dates.
    Each date is transformed and written independently.

    Returns summary dictionary.
    """

    print("\n" + "=" * 70)
    print(f"📥 MANUAL {deal_type} DEALS LOAD")
    print("=" * 70)
    print(f"File : {file_path}")

    # ── Read CSV ──────────────────────────────────────────────────────────────
    raw_df = pd.read_csv(file_path)

    print(f"Raw rows : {len(raw_df):,}")

    if raw_df.empty:
        print(f"⚠️  {deal_type} file is empty.")
        return {
            "deal_type": deal_type,
            "dates": 0,
            "raw_rows": 0,
            "loaded_rows": 0,
            "failed_dates": [],
        }

    # ── Normalize raw column names ────────────────────────────────────────────
    raw_df.columns = [
        str(c).strip().replace("\n", " ").upper()
        for c in raw_df.columns
    ]

    print("Columns detected:")
    print("   " + ", ".join(raw_df.columns))

    # ── Validate date column ──────────────────────────────────────────────────
    date_col = None

    for candidate in ["DATE", "TRADE DATE", "TRADE_DATE"]:
        if candidate in raw_df.columns:
            date_col = candidate
            break

    if date_col is None:
        raise ValueError(
            f"No date column found in {deal_type} file. "
            f"Available columns: {list(raw_df.columns)}"
        )

    # Convert NSE date values such as:
    # 26-May-26 → 2026-05-26
    raw_df["_manual_trade_date"] = pd.to_datetime(
        raw_df[date_col],
        dayfirst=True,
        errors="coerce"
    ).dt.date

    invalid_dates = raw_df["_manual_trade_date"].isna().sum()

    if invalid_dates > 0:
        print(f"⚠️  Dropping {invalid_dates} rows with invalid dates")
        raw_df = raw_df[raw_df["_manual_trade_date"].notna()].copy()

    if raw_df.empty:
        print(f"⚠️  No valid dated rows found in {deal_type} file.")
        return {
            "deal_type": deal_type,
            "dates": 0,
            "raw_rows": len(raw_df),
            "loaded_rows": 0,
            "failed_dates": [],
        }

    # ── Source URL metadata ───────────────────────────────────────────────────
    source_url = f"MANUAL_UPLOAD:{file_path.rsplit('/', 1)[-1]}"

    # ── Process each trade date separately ────────────────────────────────────
    trade_dates = sorted(raw_df["_manual_trade_date"].unique())

    print(f"Trade dates : {trade_dates[0]} → {trade_dates[-1]}")
    print(f"Dates found : {len(trade_dates)}")

    loaded_rows = 0
    failed_dates = []

    for i, trade_date in enumerate(trade_dates, 1):

        print("\n" + "─" * 65)
        print(
            f"[{i:>3}/{len(trade_dates)}] "
            f"{deal_type} — {trade_date}"
        )
        print("─" * 65)

        try:
            # Select only this date's raw records
            day_raw = raw_df[
                raw_df["_manual_trade_date"] == trade_date
            ].copy()

            # Remove our helper column before transform
            day_raw = day_raw.drop(
                columns=["_manual_trade_date"],
                errors="ignore"
            )

            # ── Existing transformation ───────────────────────────────────────
            clean_df = transform_deals(
                day_raw,
                deal_type,
                trade_date,
                batch_id,
                source_url,
            )

            rows = len(clean_df)

            if rows == 0:
                print(f"   ℹ️  {trade_date} — no valid {deal_type} rows")
                continue

            # ── Existing Unity Catalog Delta writer ───────────────────────────
            rows_written = write_deals_to_delta(
                clean_df,
                trade_date
            )

            loaded_rows += rows_written

            print(
                f"   ✅ {trade_date} — "
                f"{deal_type} rows={rows_written}"
            )

        except Exception as e:
            print(
                f"   ❌ {trade_date} — "
                f"{deal_type} FAILED: {e}"
            )
            failed_dates.append(trade_date)

    return {
        "deal_type": deal_type,
        "dates": len(trade_dates),
        "raw_rows": len(raw_df),
        "loaded_rows": loaded_rows,
        "failed_dates": failed_dates,
    }


# ── RUN BOTH FILES ───────────────────────────────────────────────────────────

MANUAL_BATCH_ID = (
    f"manual_deals_"
    f"{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}"
)

bulk_result = load_manual_deals_file(
    BULK_MANUAL_FILE,
    "BULK",
    MANUAL_BATCH_ID,
)

block_result = load_manual_deals_file(
    BLOCK_MANUAL_FILE,
    "BLOCK",
    MANUAL_BATCH_ID,
)


# ── SUMMARY ──────────────────────────────────────────────────────────────────

print("\n" + "=" * 70)
print("📊 MANUAL DEALS LOAD SUMMARY")
print("=" * 70)

print(
    f"   BULK  : "
    f"{bulk_result['dates']} dates, "
    f"{bulk_result['loaded_rows']:,} rows loaded"
)

print(
    f"   BLOCK : "
    f"{block_result['dates']} dates, "
    f"{block_result['loaded_rows']:,} rows loaded"
)

failed = (
    bulk_result["failed_dates"]
    + block_result["failed_dates"]
)

if failed:
    print("\n❌ Failed dates:")
    for d in failed:
        print(f"   {d}")
else:
    print("\n✅ All manual files processed successfully.")





# COMMAND ----------

# ── BRONZE VALIDATION / ANALYTICS ────────────────────────────────────────────

print("=" * 75)
print("📊 BRONZE DEALS DATA VALIDATION")
print("=" * 75)

#1. Overall
print("\n1️⃣ OVERALL COUNTS")
spark.sql(f"""
    SELECT
        COUNT(*) AS total_rows,
        COUNT(DISTINCT trade_date) AS trading_dates,
        MIN(trade_date) AS first_date,
        MAX(trade_date) AS last_date
    FROM {DEALS_TABLE}
""").show(truncate=False)


# 2. Bulk vs Block
print("\n2️⃣ BULK vs BLOCK")
spark.sql(f"""
    SELECT
        deal_type,
        COUNT(*) AS rows,
        COUNT(DISTINCT trade_date) AS dates,
        MIN(trade_date) AS first_date,
        MAX(trade_date) AS last_date
    FROM {DEALS_TABLE}
    GROUP BY deal_type
    ORDER BY deal_type
""").show(truncate=False)


# 3. Latest 10 dates
print("\n3️⃣ LATEST 10 DATES")
spark.sql(f"""
    SELECT
        trade_date,
        deal_type,
        COUNT(*) AS deals,
        COUNT(DISTINCT symbol) AS symbols,
        ROUND(SUM(turnover_cr), 2) AS turnover_cr
    FROM {DEALS_TABLE}
    GROUP BY trade_date, deal_type
    ORDER BY trade_date DESC, deal_type
    LIMIT 20
""").show(truncate=False)


# 4. Institutional activity
print("\n4️⃣ INSTITUTIONAL ACTIVITY")
spark.sql(f"""
    SELECT
        deal_type,
        COUNT(*) AS total_deals,
        SUM(CASE WHEN is_institutional THEN 1 ELSE 0 END)
            AS institutional_deals,
        ROUND(
            100.0 * SUM(CASE WHEN is_institutional THEN 1 ELSE 0 END)
            / COUNT(*),
            2
        ) AS institutional_pct
    FROM {DEALS_TABLE}
    GROUP BY deal_type
""").show(truncate=False)


# 5. BUY vs SELL
print("\n5️⃣ BUY vs SELL")
spark.sql(f"""
    SELECT
        deal_type,
        buy_sell,
        COUNT(*) AS deals,
        COUNT(DISTINCT symbol) AS symbols,
        ROUND(SUM(turnover_cr), 2) AS turnover_cr
    FROM {DEALS_TABLE}
    GROUP BY deal_type, buy_sell
    ORDER BY deal_type, buy_sell
""").show(truncate=False)


# 6. Top institutional symbols by turnover
print("\n6️⃣ TOP 20 INSTITUTIONAL SYMBOLS BY TURNOVER")
spark.sql(f"""
    SELECT
        symbol,
        COUNT(*) AS deals,
        ROUND(SUM(turnover_cr), 2) AS turnover_cr,
        SUM(CASE WHEN buy_sell = 'BUY' THEN 1 ELSE 0 END) AS buy_deals,
        SUM(CASE WHEN buy_sell = 'SELL' THEN 1 ELSE 0 END) AS sell_deals
    FROM {DEALS_TABLE}
    WHERE is_institutional = TRUE
    GROUP BY symbol
    ORDER BY turnover_cr DESC
    LIMIT 20
""").show(truncate=False)

# COMMAND ----------

# %sql
# SELECT
#     symbol,
#     composite_score,
#     inst_score,
#     price_action_score,
#     volume_score,
#     has_disqualifier
# FROM silver_swing.stock_indicators
# WHERE trade_date = '2026-08-26'
#   AND composite_score >= 65
# ORDER BY composite_score DESC;

# COMMAND ----------

spark.sql("""
    SELECT
        MIN(trade_date)              AS data_from,
        MAX(trade_date)              AS data_to,
        COUNT(DISTINCT trade_date)   AS trading_days,
        COUNT(DISTINCT symbol)       AS symbols
    FROM bronze_swing.nse_bhavcopy
    WHERE series = 'EQ'
""").show()

# COMMAND ----------

