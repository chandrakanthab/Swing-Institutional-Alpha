# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# ============================================================
# NOTEBOOK  : silver_fundamentals_cache
# LAYER     : Silver (weekly refresh)
# PURPOSE   : Scrape Screener.in fundamentals for Nifty 500
#             PE / ROE / ROCE / D/E / PAT growth
#             Stored in silver_swing.fundamental_cache
#             Silver indicators notebook reads from this table.
#
# WHY SEPARATE NOTEBOOK:
#   Fundamentals change quarterly, not daily.
#   Scraping 500 stocks takes ~15 min → wrong to do this daily.
#   Weekly refresh on Sunday is enough.
#   Silver's scoring reads from cache → zero scraping on weekdays.
#
# SCHEDULE  : Every Sunday at 19:30 IST
# AUTHOR    : Chandu | Swing Trading System
# VERSION   : 1.0
# ============================================================

# COMMAND ----------

import requests
import pandas as pd
import time
import random
import uuid
from datetime import datetime, date
from typing import Optional, Dict
from bs4 import BeautifulSoup

from pyspark.sql import functions as F
from delta.tables import DeltaTable

print("✅ Imports loaded")

# COMMAND ----------

# ── CONFIGURATION ────────────────────────────────────────────────────────────

DB_SILVER      = "silver_swing"
DB_BRONZE      = "bronze_swing"

FUND_TABLE     = f"{DB_SILVER}.fundamental_cache"
BHAVCOPY_TABLE = f"{DB_BRONZE}.nse_bhavcopy"

SCREENER_URL   = "https://www.screener.in/company/{symbol}/consolidated/"
SCREENER_ALT   = "https://www.screener.in/company/{symbol}/"

# Screener is strict with rate limits — be polite
DELAY_BETWEEN_REQUESTS = (3.0, 6.0)
BATCH_PAUSE            = (20, 30)
REQUEST_TIMEOUT        = 25
MAX_RETRIES            = 2

SCREENER_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
    "Accept":     "text/html,application/xhtml+xml,*/*;q=0.9",
    "Referer":    "https://www.screener.in/",
}

print("✅ Configuration loaded")
print(f"   Bronze table : {BHAVCOPY_TABLE}")
print(f"   Silver table : {FUND_TABLE}")

# COMMAND ----------

# ── DELTA SCHEMA ─────────────────────────────────────────────────────────────

def setup_fund_schema():
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB_SILVER}")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {FUND_TABLE} (
            symbol          STRING      NOT NULL,
            pe_ratio        DOUBLE      COMMENT 'Price-to-earnings (TTM)',
            roe_pct         DOUBLE      COMMENT 'Return on equity %',
            roce_pct        DOUBLE      COMMENT 'Return on capital employed %',
            debt_equity     DOUBLE      COMMENT 'Debt to equity ratio',
            pat_growth_pct  DOUBLE      COMMENT 'PAT growth % (YoY latest quarter)',
            market_cap_cr   DOUBLE      COMMENT 'Market cap in crores',
            sales_growth_3y DOUBLE      COMMENT 'Sales CAGR 3 years %',
            is_profitable   BOOLEAN     COMMENT 'Latest quarter is profitable',
            is_latest       BOOLEAN     NOT NULL COMMENT 'True = most recent scrape',
            scraped_date    DATE        NOT NULL,
            scrape_status   STRING      COMMENT 'OK / FAILED / BLOCKED',
            error_msg       STRING,
            _load_ts        TIMESTAMP,
            _batch_id       STRING
        )
        USING DELTA
        COMMENT 'Screener.in fundamentals cache — refreshed weekly'
        TBLPROPERTIES ('delta.autoOptimize.optimizeWrite' = 'true')
    """)
    print(f"✅ Table: {FUND_TABLE}")

setup_fund_schema()

# COMMAND ----------

# ── CELL 4: NIFTY 500 UNIVERSE ───────────────────────────────────────────────

def load_nifty500_symbols():
    """
    Load Nifty 500 constituent symbols directly from NSE.

    Primary source:
        NSE official Nifty 500 constituent CSV

    Important:
        No fallback to Bronze EQ universe.
        The Fundamentals Cache is strictly Nifty 500.
        If NSE cannot provide the constituent list, fail rather
        than accidentally scraping 2,500+ stocks.
    """

    NSE_INDEX_URL = (
        "https://nsearchives.nseindia.com/content/indices/"
        "ind_nifty500list.csv"
    )

    HEADERS = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36"
        ),
        "Referer": "https://www.nseindia.com/",
    }

    try:
        resp = requests.get(
            NSE_INDEX_URL,
            headers=HEADERS,
            timeout=20
        )
        resp.raise_for_status()

        df = pd.read_csv(
            pd.io.common.StringIO(resp.text)
        )

        # NSE normally provides "Symbol"
        sym_col = next(
            c for c in df.columns
            if "symbol" in c.lower()
        )

        symbols = (
            df[sym_col]
            .dropna()
            .astype(str)
            .str.strip()
            .str.upper()
            .drop_duplicates()
            .tolist()
        )

        # Sanity check — do not silently accept an unexpected universe
        if not (450 <= len(symbols) <= 550):
            raise ValueError(
                f"Unexpected Nifty 500 universe size: {len(symbols)}"
            )

        print(
            f"✅ Nifty 500 universe loaded from NSE: "
            f"{len(symbols)} symbols"
        )

        return symbols

    except Exception as e:
        raise RuntimeError(
            f"❌ Could not load Nifty 500 constituent list from NSE. "
            f"Fundamentals refresh stopped to prevent scraping the "
            f"wrong universe. Error: {e}"
        ) from e

# COMMAND ----------

# ── SCREENER.IN SCRAPER ───────────────────────────────────────────────────────

def parse_screener_number(text: str) -> Optional[float]:
    """
    Parse numbers from Screener.in HTML.
    Handles: '15.4%', '₹2,340 Cr', '1,234.56', '-12.3', '--'
    Returns float or None.
    """
    if not text:
        return None
    text = str(text).strip()
    if text in ("--", "-", "NA", "N/A", ""):
        return None
    # Remove currency, commas, %, Cr
    for ch in ["₹", ",", "%", " Cr", " cr", "Cr"]:
        text = text.replace(ch, "")
    text = text.strip()
    try:
        return float(text)
    except ValueError:
        return None


def scrape_screener(symbol: str, session: requests.Session) -> Dict:
    """
    Scrape key fundamentals from Screener.in for one stock.

    Screener.in page structure (as of 2025–2026):
    - '#top-ratios' ul/li contains: Market Cap, PE, Book Value, Div Yield, ROCE, ROE, FV
    - '#profit-loss' table has quarterly PAT data
    - Debt/Equity is in balance sheet section

    This is HTML scraping — may need updates if Screener changes their layout.
    """
    base = {"symbol": symbol, "scrape_status": "FAILED"}

    # Try consolidated first, then standalone
    for url_template in [SCREENER_URL, SCREENER_ALT]:
        url = url_template.format(symbol=symbol)
        try:
            resp = session.get(url, timeout=REQUEST_TIMEOUT)
            if resp.status_code == 404:
                continue
            if resp.status_code == 429:
                # Rate limited — wait and retry
                wait = random.uniform(30, 60)
                print(f"   ⏱  Rate limited. Waiting {wait:.0f}s...")
                time.sleep(wait)
                resp = session.get(url, timeout=REQUEST_TIMEOUT)
            resp.raise_for_status()
            break
        except Exception as e:
            base["error_msg"] = str(e)[:200]
            continue
    else:
        return base   # Both URLs failed

    try:
        soup = BeautifulSoup(resp.text, "html.parser")

        result = {"symbol": symbol, "scrape_status": "OK"}

        # ── Top ratios section ──────────────────────────────────────────────────
        # Screener uses #top-ratios > ul > li with name-value structure
        ratios_div = soup.find(id="top-ratios")
        if ratios_div:
            items = ratios_div.find_all("li")
            for item in items:
                name_el = item.find("span", class_="name")
                val_el  = item.find("span", class_="nowrap")
                if not name_el or not val_el:
                    continue
                name = name_el.get_text(strip=True).lower()
                val  = val_el.get_text(strip=True)

                if "p/e" in name or "price/e" in name:
                    result["pe_ratio"] = parse_screener_number(val)
                elif "roe" in name:
                    result["roe_pct"] = parse_screener_number(val)
                elif "roce" in name:
                    result["roce_pct"] = parse_screener_number(val)
                elif "market cap" in name:
                    result["market_cap_cr"] = parse_screener_number(val)

        # ── Debt/Equity from balance sheet ─────────────────────────────────────
        # Screener shows D/E in the ratios table too (some pages)
        debt_row = soup.find(string=lambda t: t and "Debt to Equity" in t)
        if debt_row:
            parent = debt_row.find_parent("tr")
            if parent:
                cells = parent.find_all("td")
                if cells:
                    # Last non-empty cell is most recent
                    for cell in reversed(cells):
                        val = parse_screener_number(cell.get_text(strip=True))
                        if val is not None:
                            result["debt_equity"] = val
                            break

        # ── PAT from quarterly P&L table ──────────────────────────────────────
        pl_section = soup.find(id="profit-loss")
        if pl_section:
            rows = pl_section.find_all("tr")
            for row in rows:
                label_cell = row.find("td")
                if label_cell and "net profit" in label_cell.get_text(strip=True).lower():
                    cells = row.find_all("td")
                    # cells[0] = label, cells[-1] = TTM, cells[-2] = latest quarter
                    vals = []
                    for cell in cells[1:]:
                        v = parse_screener_number(cell.get_text(strip=True))
                        if v is not None:
                            vals.append(v)
                    if len(vals) >= 2:
                        latest  = vals[-1]
                        prev    = vals[-2]
                        result["is_profitable"]  = latest > 0
                        if prev != 0:
                            result["pat_growth_pct"] = round((latest - prev) / abs(prev) * 100, 2)
                    break

        return result

    except Exception as e:
        base["error_msg"] = str(e)[:300]
        return base


# COMMAND ----------

# ── MAIN SCRAPE FUNCTION ──────────────────────────────────────────────────────

def run_fundamentals_refresh():
    """
    Scrape Screener.in for all Nifty 500 stocks.
    Takes ~15–20 minutes with polite delays.
    Run every Sunday.
    """

    today = date.today()

    batch_id = (
        f"fund_{today.strftime('%Y%m%d')}_"
        f"{datetime.utcnow().strftime('%H%M%S')}"
    )

    # ── Get Nifty 500 universe ────────────────────────────────────────────────
    symbols = load_nifty500_symbols()

    print(f"{'='*55}")
    print(f"💰 FUNDAMENTALS REFRESH — {today}")
    print(f"   Symbols to scrape: {len(symbols)}")
    print(f"   Estimated time: {len(symbols) * 4 // 60} min")
    print(f"{'='*55}\n")

    session = requests.Session()
    session.headers.update(SCREENER_HEADERS)

    results = []
    ok_count = 0
    fail_count = 0

    # ── Scrape each stock ─────────────────────────────────────────────────────
    for i, symbol in enumerate(symbols, 1):

        print(
            f"[{i:>3}/{len(symbols)}] "
            f"{symbol:<15}",
            end=" "
        )

        row = scrape_screener(symbol, session)

        row["scraped_date"] = today
        row["is_latest"] = True
        row["_load_ts"] = datetime.utcnow()
        row["_batch_id"] = batch_id

        results.append(row)

        if row["scrape_status"] == "OK":
            ok_count += 1

            pe = row.get("pe_ratio")
            roe = row.get("roe_pct")

            print(f"✅ PE={pe} ROE={roe}")

        else:
            fail_count += 1

            print(
                f"❌ "
                f"{row.get('error_msg', '')[:40]}"
            )

        # ── Polite delay ──────────────────────────────────────────────────────
        time.sleep(
            random.uniform(*DELAY_BETWEEN_REQUESTS)
        )

        if i % 20 == 0:
            pause = random.uniform(*BATCH_PAUSE)

            print(
                f"\n   Pausing {pause:.0f}s "
                f"after {i} stocks...\n"
            )

            time.sleep(pause)

    # ── WRITE TO UNITY CATALOG ────────────────────────────────────────────────

    print(f"\n{'='*55}")
    print(f"Writing {len(results)} rows to {FUND_TABLE}...")
    print(f"{'='*55}")

    # ── Mark previous latest records as not latest ────────────────────────────
    if spark.catalog.tableExists(FUND_TABLE):

        print(
            "🔄 Marking previous records "
            "as is_latest = false..."
        )

        DeltaTable.forName(
            spark,
            FUND_TABLE
        ).update(
            condition=F.col("is_latest") == True,
            set={
                "is_latest": F.lit(False)
            }
        )

    # ── Pandas → Spark ─────────────────────────────────────────────────────────
    pdf = pd.DataFrame(results)

    sdf = spark.createDataFrame(pdf)

    sdf = sdf.withColumn(
        "scraped_date",
        F.to_date(
            F.col("scraped_date").cast("string")
        )
    )

    # ── Write to Unity Catalog managed Delta table ─────────────────────────────
    sdf.write \
        .format("delta") \
        .mode("append") \
        .saveAsTable(FUND_TABLE)

    # ── Summary ────────────────────────────────────────────────────────────────
    print(f"✅ Fundamentals written successfully")
    print(f"   Table       : {FUND_TABLE}")
    print(f"   Rows        : {len(results)}")
    print(f"   OK          : {ok_count}")
    print(f"   FAILED      : {fail_count}")
    print(f"   Batch       : {batch_id}")
    print(f"   Scrape date : {today}")
    print()
    print(
        "✅ Silver will use these fundamentals "
        "for the next 7 days."
    )

    # Return useful information to the caller
    return {
        "scraped_date": today,
        "batch_id": batch_id,
        "symbols": len(symbols),
        "rows": len(results),
        "ok": ok_count,
        "failed": fail_count,
    }

# COMMAND ----------

# MAIN
run_fundamentals_refresh()

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM silver_swing.fundamental_cache
# MAGIC ORDER BY scraped_date DESC;