# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# ============================================================
# NOTEBOOK  : silver_stock_indicators
# LAYER     : Silver (computation)
# PURPOSE   : Read Bronze tables → compute all technical
#             indicators + scores → write Silver tables
#             Manage observation list (stocks being tracked)
#
# READS FROM:
#   bronze_swing.nse_bhavcopy          (daily OHLCV + delivery)
#   bronze_swing.nse_bulk_block_deals  (institutional deals)
#   silver_swing.fundamental_cache     (weekly PE/ROE/ROCE/D/E)
#
# WRITES TO:
#   silver_swing.stock_indicators   (all scores, one row/stock/day)
#   silver_swing.observation_list   (active observation list)
#
# SCHEDULE  : Daily at 18:00 IST (Mon–Fri)
#             Runs 45 min after bulk deals job finishes
# AUTHOR    : Chandu | GPI Swing Trading System
# VERSION   : 1.0
# ============================================================

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver Layer — Stock Indicators + Scoring
# MAGIC All 4 scores (inst/price-action/volume/fundamentals) computed here.
# MAGIC Gold reads from `observation_list` to generate BUY signals.

# COMMAND ----------

# ── CELL 1: IMPORTS ──────────────────────────────────────────────────────────

import numpy as np
import pandas as pd
import requests
import time
import random
import uuid
from datetime import datetime, date, timedelta
from typing import Optional, Tuple, List, Dict

from pyspark.sql import functions as F, Row, Window
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    LongType, DateType, TimestampType, BooleanType, IntegerType
)
from delta.tables import DeltaTable

print("✅ Imports loaded")

# COMMAND ----------

import numpy as np
import pandas as pd
from typing import Optional

# COMMAND ----------

# DBTITLE 1,CELL 2: CONFIGURATION
# ── CELL 2: CONFIGURATION ────────────────────────────────────────────────────

# ── Table names ───────────────────────────────────────────────────────────────
# Unity Catalog managed tables — no DBFS paths required.

DB_BRONZE  = "bronze_swing"
DB_SILVER  = "silver_swing"

BHAVCOPY_TABLE    = f"{DB_BRONZE}.nse_bhavcopy"
BULK_TABLE        = f"{DB_BRONZE}.nse_bulk_block_deals"

INDICATORS_TABLE  = f"{DB_SILVER}.stock_indicators"
OBSERVATION_TABLE = f"{DB_SILVER}.observation_list"
FUND_CACHE_TABLE  = f"{DB_SILVER}.fundamental_cache"


# ── Lookback windows ─────────────────────────────────────────────────────────
HISTORY_DAYS          = 260    # trading days of history loaded per run
BULK_DEALS_LOOKBACK   = 14    # days to look back for bulk/block deals
MIN_HISTORY_REQUIRED  = 30    # min trading days before computing indicators


# ── Scoring thresholds ───────────────────────────────────────────────────────
OBSERVATION_ENTRY_THRESHOLD  = 18   # inst_score >= 18 to enter observation
SIGNAL_THRESHOLD             = 65   # composite >= 65 to generate BUY signal
OBSERVATION_MAX_DAYS          = 30   # auto-expire after 30 days with no signal
OBSERVATION_INVALIDATE_DROP  = 5.0  # % drop from entry price → invalidate


# ── Technical indicator parameters ───────────────────────────────────────────
RSI_PERIOD   = 14
ADX_PERIOD   = 14

EMA_SHORT    = 20
EMA_MID      = 50
EMA_LONG     = 200

MACD_FAST    = 12
MACD_SLOW    = 26
MACD_SIGNAL  = 9

VOL_MA_DAYS  = 20

NIFTY_CLOSE = None                  # set to a date-indexed pandas Series once the Nifty Bronze table exists
APPLY_EXTRA_TO_COMPOSITE = False   # record-only: extras are collected but NOT added to composite (revisit after 3–4 weeks of data)

# ── Configuration check ──────────────────────────────────────────────────────
print("✅ Configuration loaded")
print()
print("📦 Bronze tables:")
print(f"   Bhavcopy : {BHAVCOPY_TABLE}")
print(f"   Deals    : {BULK_TABLE}")
print()
print("📦 Silver tables:")
print(f"   Indicators  : {INDICATORS_TABLE}")
print(f"   Observation : {OBSERVATION_TABLE}")
print(f"   Fund cache  : {FUND_CACHE_TABLE}")

# COMMAND ----------

# ── CELL 3: DELTA SCHEMA SETUP ───────────────────────────────────────────────

def setup_silver_schemas():
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB_SILVER}")

    # ── stock_indicators: one row per stock per trading day ───────────────────
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {INDICATORS_TABLE} (

            -- ── Identity ──────────────────────────────────────────────────────
            trade_date      DATE        NOT NULL COMMENT 'Trading date (partition key)',
            symbol          STRING      NOT NULL COMMENT 'NSE symbol',

            -- ── Price (latest day snapshot) ──────────────────────────────────
            close_price     DOUBLE      COMMENT 'Closing price',
            open_price      DOUBLE,
            high_price      DOUBLE,
            low_price       DOUBLE,
            total_traded_qty LONG,

            -- ── EMA levels ────────────────────────────────────────────────────
            ema_20          DOUBLE      COMMENT 'Exponential MA 20-day',
            ema_50          DOUBLE      COMMENT 'Exponential MA 50-day',
            ema_200         DOUBLE      COMMENT 'Exponential MA 200-day',

            -- ── Momentum ──────────────────────────────────────────────────────
            rsi_14          DOUBLE      COMMENT 'RSI Wilder 14-period',
            macd_line       DOUBLE      COMMENT 'MACD line (12,26)',
            macd_signal     DOUBLE      COMMENT 'MACD signal (9)',
            macd_hist       DOUBLE      COMMENT 'MACD histogram',
            adx_14          DOUBLE      COMMENT 'ADX 14-period',
            adx_plus_di     DOUBLE      COMMENT '+DI',
            adx_minus_di    DOUBLE      COMMENT '-DI',

            -- ── Price/EMA relationship (for scoring) ─────────────────────────
            pct_above_ema20     DOUBLE  COMMENT '(close - ema20) / ema20 * 100',
            pct_above_ema50     DOUBLE  COMMENT '(close - ema50) / ema50 * 100',
            ema20_above_ema50   BOOLEAN COMMENT 'EMA20 > EMA50 (bullish alignment)',

            -- ── Volume ────────────────────────────────────────────────────────
            vol_20d_avg         LONG    COMMENT '20-day average volume',
            vol_ratio_today     DOUBLE  COMMENT 'today volume / 20d avg',
            vol_slope_5d        DOUBLE  COMMENT 'Linear slope of volume last 5 days',

            -- ── Bull/Bear volume pattern ──────────────────────────────────────
            bull_vol_avg_ratio  DOUBLE  COMMENT 'Avg vol-ratio on bullish candles (10d)',
            bear_vol_avg_ratio  DOUBLE  COMMENT 'Avg vol-ratio on bearish candles (10d)',
            bull_bear_vol_ratio DOUBLE  COMMENT 'bull / bear ratio (>1.5 = institutional)',

            -- ── Delivery analysis ─────────────────────────────────────────────
            deliv_per_today     DOUBLE  COMMENT 'Delivery % today',
            deliv_up_day_avg    DOUBLE  COMMENT 'Avg delivery % on up days (10d)',
            deliv_dn_day_avg    DOUBLE  COMMENT 'Avg delivery % on down days (10d)',
            delivery_slope_5d   DOUBLE  COMMENT 'Slope of delivery % last 5 days',

            -- ── VCP (Volatility Contraction Pattern) ──────────────────────────
            vcp_detected        BOOLEAN COMMENT 'True if 3 contracting weekly ranges',
            vcp_week1_range_pct DOUBLE  COMMENT 'Range % of latest week',
            vcp_week2_range_pct DOUBLE  COMMENT 'Range % of week before',
            vcp_week3_range_pct DOUBLE  COMMENT 'Range % of two weeks before',
            vcp_contraction_ratio DOUBLE COMMENT 'week3_range / week1_range',
            tight_range_days    INTEGER COMMENT 'Consecutive days with range < 1.5%',

            -- ── Bulk/Block deal confirmation ──────────────────────────────────
            inst_buy_count      INTEGER COMMENT 'Institutional buy deals last 14d',
            unique_inst_buyers  INTEGER COMMENT 'Distinct institutions buying last 14d',
            has_block_deal      BOOLEAN COMMENT 'Block deal in last 14d',
            promoter_buying     BOOLEAN COMMENT 'Promoter buy in last 14d',
            inst_buy_turnover_cr DOUBLE COMMENT 'Institutional buy value (Cr) last 14d',

            -- ── Fundamental scores (from cache) ──────────────────────────────
            pe_ratio            DOUBLE,
            roe_pct             DOUBLE,
            roce_pct            DOUBLE,
            debt_equity         DOUBLE,
            pat_growth_pct      DOUBLE,

            -- ── 52-week levels ────────────────────────────────────────────────
            high_52w            DOUBLE,
            low_52w             DOUBLE,
            pct_from_52w_high   DOUBLE,
            pct_from_52w_low    DOUBLE,  -- used for extension check

            -- ── Scores (0–100 total) ──────────────────────────────────────────
            inst_score          INTEGER COMMENT '0–35 institutional footprint',
            price_action_score  INTEGER COMMENT '0–30 price action setup',
            volume_score        INTEGER COMMENT '0–20 volume pattern',
            fund_score          INTEGER COMMENT '0–15 fundamentals',
            composite_score     INTEGER COMMENT '0–100 total',

            -- ── Disqualifiers ─────────────────────────────────────────────────
            has_disqualifier    BOOLEAN COMMENT 'Any hard disqualifier present',
            disqualifier_reason STRING  COMMENT 'Which disqualifier triggered',

            -- ── Audit ─────────────────────────────────────────────────────────
            days_of_history     INTEGER COMMENT 'Trading days of data available',
            _load_ts            TIMESTAMP,
            _batch_id           STRING
        )
        USING DELTA
        PARTITIONED BY (trade_date)
        COMMENT 'Silver — per-stock daily indicators and composite scores'
        TBLPROPERTIES (
            'delta.autoOptimize.optimizeWrite' = 'true',
            'delta.autoOptimize.autoCompact'   = 'true',
            'delta.enableChangeDataFeed'        = 'true'
        )
    """)
    print(f"✅ Table: {INDICATORS_TABLE}")

    # ── observation_list: active watch list ──────────────────────────────────
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {OBSERVATION_TABLE} (
            symbol                  STRING      NOT NULL,
            first_observed_date     DATE        NOT NULL COMMENT 'When inst_score first crossed 18',
            entry_price             DOUBLE      NOT NULL COMMENT 'Close price on first observed date',
            days_in_observation     INTEGER     COMMENT 'Days since first_observed_date',
            current_composite_score INTEGER     COMMENT 'Latest composite score',
            current_inst_score      INTEGER,
            current_pa_score        INTEGER,
            current_vol_score       INTEGER,
            status                  STRING      NOT NULL
                                                COMMENT 'ACTIVE / SIGNALED / EXPIRED / INVALIDATED',
            signal_date             DATE        COMMENT 'Date when composite >= 65',
            invalidation_reason     STRING      COMMENT 'Why removed if EXPIRED/INVALIDATED',
            last_updated_date       DATE        NOT NULL,
            _load_ts                TIMESTAMP
        )
        USING DELTA
        COMMENT 'Silver — observation list (stocks being tracked daily)'
        TBLPROPERTIES ('delta.autoOptimize.optimizeWrite' = 'true')
    """)
    print(f"✅ Table: {OBSERVATION_TABLE}")
    print("\n✅ Silver schema setup complete.")

setup_silver_schemas()

# COMMAND ----------

# ── CELL 4: NIFTY 500 UNIVERSE ───────────────────────────────────────────────

def load_nifty500_symbols() -> List[str]:
    """
    Load Nifty 500 constituent symbols.

    Primary: NSE CSV download
    Fallback: Use all EQ symbols present in bronze bhavcopy
              (broader, but avoids any single-point-of-failure)
    """
    NSE_INDEX_URL = (
        "https://nsearchives.nseindia.com/content/indices/"
        "ind_nifty500list.csv"
    )
    HEADERS = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
        "Referer": "https://www.nseindia.com/",
    }

    try:
        resp = requests.get(NSE_INDEX_URL, headers=HEADERS, timeout=20)
        resp.raise_for_status()
        df = pd.read_csv(pd.io.common.StringIO(resp.text))
        # Column is typically "Symbol" in the NSE index CSV
        sym_col = next(c for c in df.columns if "symbol" in c.lower())
        symbols = df[sym_col].str.strip().str.upper().tolist()
        print(f"✅ Nifty 500 from NSE: {len(symbols)} symbols")
        return symbols
    except Exception as e:
        print(f"⚠️  NSE index download failed ({e}). Falling back to Bronze universe.")

    # Fallback: all EQ symbols in last 5 trading days of bhavcopy
    rows = spark.sql(f"""
        SELECT DISTINCT symbol
        FROM {BHAVCOPY_TABLE}
        WHERE series     = 'EQ'
        AND   trade_date >= DATE_SUB(CURRENT_DATE(), 7)
        ORDER BY symbol
    """).collect()
    symbols = [r["symbol"] for r in rows]
    print(f"✅ Universe from Bronze fallback: {len(symbols)} symbols")
    return symbols


# COMMAND ----------

# ── CELL 5: BRONZE DATA LOADER ───────────────────────────────────────────────

def load_bronze_history(symbols: List[str], history_days: int = HISTORY_DAYS) -> pd.DataFrame:
    """
    Load OHLCV + delivery history from Bronze for all symbols.

    Returns a pandas DataFrame sorted by (symbol, trade_date).
    For 500 stocks × 65 days = ~32,500 rows → comfortably in-memory.
    """
    sym_list = "', '".join(symbols)
    cutoff   = (date.today() - timedelta(days=history_days * 2)).isoformat()

    sdf = spark.sql(f"""
        SELECT
            trade_date, symbol, series,
            open_price, high_price, low_price, close_price,
            total_traded_qty, deliv_qty, deliv_per,
            is_bullish, price_change_pct, day_range_pct
        FROM {BHAVCOPY_TABLE}
        WHERE symbol IN ('{sym_list}')
        AND   series     = 'EQ'
        AND   trade_date >= '{cutoff}'
        ORDER BY symbol, trade_date
    """)

    pdf = sdf.toPandas()
    pdf["trade_date"] = pd.to_datetime(pdf["trade_date"]).dt.date

    # Keep only last HISTORY_DAYS TRADING days per symbol
    # (calendar days filter above is loose — this tightens it)
    all_dates = sorted(pdf["trade_date"].unique())
    if len(all_dates) > history_days:
        cutoff_date = all_dates[-history_days]
        pdf = pdf[pdf["trade_date"] >= cutoff_date]

    print(f"✅ Bronze loaded: {len(pdf):,} rows | "
          f"{pdf['symbol'].nunique()} symbols | "
          f"{pdf['trade_date'].min()} → {pdf['trade_date'].max()}")
    return pdf.sort_values(["symbol", "trade_date"]).reset_index(drop=True)


def load_bulk_deals_summary(symbols: List[str]) -> pd.DataFrame:
    """
    Load institutional deal summary (last 14 days) per symbol.
    Returns one row per symbol with aggregated deal stats.
    Used for inst_score calculation.
    """
    sym_list = "', '".join(symbols)
    cutoff   = (date.today() - timedelta(days=BULK_DEALS_LOOKBACK)).isoformat()

    try:
        sdf = spark.sql(f"""
            SELECT
                symbol,
                SUM(CASE WHEN is_institutional AND buy_sell='BUY'
                         THEN 1 ELSE 0 END)                         AS inst_buy_count,
                COUNT(DISTINCT CASE WHEN is_institutional AND buy_sell='BUY'
                                    THEN client_name END)           AS unique_inst_buyers,
                MAX(CASE WHEN deal_type='BLOCK' THEN 1 ELSE 0 END)  AS has_block_deal,
                MAX(CASE WHEN client_type='PROMOTER' AND buy_sell='BUY'
                         THEN 1 ELSE 0 END)                         AS promoter_buying,
                SUM(CASE WHEN is_institutional AND buy_sell='BUY'
                         THEN COALESCE(turnover_cr, 0) ELSE 0 END)  AS inst_buy_turnover_cr
            FROM {BULK_TABLE}
            WHERE symbol     IN ('{sym_list}')
            AND   trade_date >= '{cutoff}'
            GROUP BY symbol
        """)
        pdf = sdf.toPandas()
        print(f"✅ Bulk deals loaded: {len(pdf)} symbols with deal activity")
        return pdf
    except Exception as e:
        print(f"⚠️  Bulk deals load failed ({e}). Using empty frame.")
        return pd.DataFrame(columns=[
            "symbol","inst_buy_count","unique_inst_buyers",
            "has_block_deal","promoter_buying","inst_buy_turnover_cr"
        ])


def load_fundamental_cache() -> pd.DataFrame:
    """Load fundamental scores from weekly-refreshed Silver cache."""
    try:
        sdf = spark.sql(f"""
            SELECT symbol, pe_ratio, roe_pct, roce_pct,
                   debt_equity, pat_growth_pct
            FROM {FUND_CACHE_TABLE}
            WHERE is_latest = true
        """)
        pdf = sdf.toPandas()
        print(f"✅ Fundamentals cache: {len(pdf)} symbols")
        return pdf
    except Exception:
        print("⚠️  Fundamental cache not found. Fund score will be 0 until populated.")
        return pd.DataFrame(columns=[
            "symbol","pe_ratio","roe_pct","roce_pct","debt_equity","pat_growth_pct"
        ])


# COMMAND ----------

# Turn features on/off (override in a notebook for A/B backtests):
#   FEATURE_FLAGS["supertrend"] = False
FEATURE_FLAGS = {
    "supertrend":    True,
    "adx_dir":       True,
    "weekly_candle": True,
    "rel_strength":  True,
}
 
# Total adjustment is capped so the base 100-point score still dominates.
# Recalibrate this (and SIGNAL_THRESHOLD) from backtest results.
EXTRA_CAP = 10
 
# COMMAND ----------
def compute_atr(high: pd.Series, low: pd.Series, close: pd.Series, period: int = 14) -> pd.Series:
    pc = close.shift(1)
    tr = pd.concat([high - low, (high - pc).abs(), (low - pc).abs()], axis=1).max(axis=1)
    return tr.ewm(alpha=1 / period, adjust=False, min_periods=period).mean()
 
 
def _adx_series(high, low, close, period: int = 14) -> pd.Series:
    pc = close.shift(1)
    tr = pd.concat([high - low, (high - pc).abs(), (low - pc).abs()], axis=1).max(axis=1)
    up, dn = high - high.shift(1), low.shift(1) - low
    pdm = pd.Series(np.where((up > dn) & (up > 0), up, 0.0), index=close.index)
    ndm = pd.Series(np.where((dn > up) & (dn > 0), dn, 0.0), index=close.index)
    atr = tr.ewm(alpha=1 / period, adjust=False, min_periods=period).mean()
    pdi = 100 * pdm.ewm(alpha=1 / period, adjust=False, min_periods=period).mean() / atr.replace(0, 1e-9)
    ndi = 100 * ndm.ewm(alpha=1 / period, adjust=False, min_periods=period).mean() / atr.replace(0, 1e-9)
    dx = 100 * (pdi - ndi).abs() / (pdi + ndi + 1e-9)
    adx = dx.ewm(alpha=1 / period, adjust=False, min_periods=period).mean()
    return adx, pdi, ndi
 
 
def compute_supertrend_direction(high, low, close, period: int = 14, multiplier: float = 3.0) -> pd.Series:
    """
    Proper Supertrend: bands only tighten while the trend holds.
    Returns +1 (bullish), -1 (bearish), 0 (not enough data yet).
    Causal: value at day t uses data up to t only, so it is safe to compute
    once on a full history and slice for backtests.
    """
    atr = compute_atr(high, low, close, period)
    hl2 = (high + low) / 2
    bu = (hl2 + multiplier * atr).values
    bl = (hl2 - multiplier * atr).values
    c = close.values
    n = len(c)
 
    fu = np.full(n, np.nan)
    fl = np.full(n, np.nan)
    direction = np.zeros(n, dtype=int)
 
    for i in range(n):
        if np.isnan(bu[i]) or np.isnan(bl[i]):
            continue
        if i == 0 or np.isnan(fu[i - 1]):
            fu[i], fl[i] = bu[i], bl[i]
            direction[i] = 1 if c[i] >= (bu[i] + bl[i]) / 2 else -1
            continue
 
        fu[i] = bu[i] if (bu[i] < fu[i - 1] or c[i - 1] > fu[i - 1]) else fu[i - 1]
        fl[i] = bl[i] if (bl[i] > fl[i - 1] or c[i - 1] < fl[i - 1]) else fl[i - 1]
 
        if direction[i - 1] == -1 and c[i] > fu[i]:
            direction[i] = 1
        elif direction[i - 1] == 1 and c[i] < fl[i]:
            direction[i] = -1
        else:
            direction[i] = direction[i - 1]
 
    return pd.Series(direction, index=close.index)
 
 
# COMMAND ----------
def supertrend_points(direction_now: int) -> int:
    return 8 if direction_now == 1 else (-5 if direction_now == -1 else 0)
 
 
def adx_direction_points(adx: pd.Series, pdi: pd.Series, ndi: pd.Series) -> int:
    """
    Direction matters more than level: 25 and falling < 18 and rising.
    ADX measures trend STRENGTH in either direction, so positive points are
    only given when +DI > -DI (the trend is up). A strong downtrend gets 0.
    """
    a = adx.dropna()
    if len(a) < 4:
        return 0
    now, prev = float(a.iloc[-1]), float(a.iloc[-4])
    rising = now > prev
    if now > 25 and rising:   pts = 10
    elif now > 25:            pts = 6
    elif now > 20 and rising: pts = 5
    elif now > 15 and rising: pts = 3
    elif now < 15:            pts = -3
    else:                     pts = 0
    trend_up = float(pdi.iloc[-1]) > float(ndi.iloc[-1])
    return pts if (trend_up or pts < 0) else 0
 
 
def week_candle_points(high, low, close, window: int = 5):
    """
    Rolling 5-day candle (no calendar-week boundary problems).
    Position of the close inside the 5-day range, plus green/red.
    Returns (points, position 0..1).
    """
    if len(close) < window + 1:
        return 0, None
    hi = float(high.tail(window).max())
    lo = float(low.tail(window).min())
    if hi <= lo:
        return 0, None
    pos = (float(close.iloc[-1]) - lo) / (hi - lo)
    green = float(close.iloc[-1]) > float(close.iloc[-window - 1])
    if pos >= 0.6 and green: return 6, pos
    if pos >= 0.5:           return 3, pos
    return -3, pos
 
 
def relative_strength_points(stock_close: pd.Series, nifty_close: Optional[pd.Series], days: int = 20):
    """
    Excess return vs Nifty in percentage points (difference, NOT ratio -
    a ratio flips sign whenever Nifty's return is negative).
    Both series must be indexed by date. Returns (points, excess_pct).
    """
    if nifty_close is None or len(nifty_close) == 0:
        return 0, None
    both = pd.concat([stock_close.rename("s"), nifty_close.rename("n")], axis=1, join="inner").dropna()
    if len(both) < days + 1:
        return 0, None
    s_ret = (both["s"].iloc[-1] / both["s"].iloc[-days - 1] - 1) * 100
    n_ret = (both["n"].iloc[-1] / both["n"].iloc[-days - 1] - 1) * 100
    excess = float(s_ret - n_ret)
    if excess >= 5:  return 8, excess
    if excess >= 1:  return 5, excess
    if excess >= -3: return 0, excess
    return -5, excess
 
 
# COMMAND ----------
def compute_extra_features(
    df: pd.DataFrame,
    nifty_close_by_date: Optional[pd.Series] = None,
    st_direction: Optional[pd.Series] = None,
) -> dict:
    """
    df must have: trade_date, high_price, low_price, close_price (sorted by date,
    last row = the day being scored).
 
    nifty_close_by_date : Series of Nifty close indexed by pandas Timestamp date
                          (None -> relative strength contributes 0)
    st_direction        : optional precomputed Supertrend series aligned to df
                          (backtest speed-up; otherwise computed here)
 
    Returns raw values (store these as Silver columns) + extra_points.
    """
    high, low, close = df["high_price"], df["low_price"], df["close_price"]
 
    # Supertrend
    if st_direction is None:
        st_direction = compute_supertrend_direction(high, low, close)
    st_now = int(st_direction.iloc[-1])
 
    # ADX direction
    adx, pdi, ndi = _adx_series(high, low, close)
    a = adx.dropna()
    adx_slope = float(a.iloc[-1] - a.iloc[-4]) if len(a) >= 4 else None
 
    # Rolling-week candle
    wk_pts, wk_pos = week_candle_points(high, low, close)
 
    # Relative strength
    stock_by_date = pd.Series(close.values, index=pd.to_datetime(df["trade_date"]).values)
    nifty = None
    if nifty_close_by_date is not None:
        nifty = nifty_close_by_date.copy()
        nifty.index = pd.to_datetime(nifty.index)
    rs_pts, rs_excess = relative_strength_points(
        pd.Series(stock_by_date.values, index=pd.to_datetime(stock_by_date.index)), nifty
    )
 
    pts = 0
    if FEATURE_FLAGS["supertrend"]:    pts += supertrend_points(st_now)
    if FEATURE_FLAGS["adx_dir"]:       pts += adx_direction_points(adx, pdi, ndi)
    if FEATURE_FLAGS["weekly_candle"]: pts += wk_pts
    if FEATURE_FLAGS["rel_strength"]:  pts += rs_pts
    pts = int(max(-EXTRA_CAP, min(EXTRA_CAP, pts)))
 
    return {
        "supertrend_dir": st_now,
        "adx_slope_3d":   adx_slope,
        "week_pos_5d":    wk_pos,
        "rs_excess_20d":  rs_excess,
        "extra_points":   pts,
    }
 

# COMMAND ----------

# ── CELL 6: TECHNICAL INDICATOR FUNCTIONS ────────────────────────────────────
# All computed from scratch (no external TA library dependency).
# Formulas match TradingView where possible.

def compute_ema(series: pd.Series, span: int) -> pd.Series:
    """
    Exponential Moving Average.
    adjust=False matches TradingView's EMA (multiplicative smoothing).
    """
    return series.ewm(span=span, adjust=False, min_periods=span).mean()


def compute_rsi(close: pd.Series, period: int = 14) -> pd.Series:
    """
    RSI using Wilder's smoothing (matches TradingView).
    Wilder's EWM alpha = 1/period.
    """
    delta    = close.diff()
    gain     = delta.clip(lower=0)
    loss     = (-delta).clip(lower=0)

    avg_gain = gain.ewm(alpha=1/period, adjust=False, min_periods=period).mean()
    avg_loss = loss.ewm(alpha=1/period, adjust=False, min_periods=period).mean()

    rs  = avg_gain / avg_loss.replace(0, 1e-9)
    rsi = 100 - (100 / (1 + rs))
    return rsi


def compute_macd(
    close: pd.Series,
    fast: int = 12, slow: int = 26, signal: int = 9
) -> Tuple[pd.Series, pd.Series, pd.Series]:
    """
    MACD line, signal line, histogram.
    Returns (macd_line, signal_line, histogram).
    """
    ema_fast   = compute_ema(close, fast)
    ema_slow   = compute_ema(close, slow)
    macd_line  = ema_fast - ema_slow
    signal_line = macd_line.ewm(span=signal, adjust=False, min_periods=signal).mean()
    histogram  = macd_line - signal_line
    return macd_line, signal_line, histogram


def compute_adx(
    high: pd.Series, low: pd.Series, close: pd.Series, period: int = 14
) -> Tuple[pd.Series, pd.Series, pd.Series]:
    """
    ADX, +DI, -DI using Wilder's smoothing.
    Returns (adx, plus_di, minus_di).

    ADX > 25 = strong trend.
    ADX rising = trend strengthening.
    """
    # True Range
    prev_close = close.shift(1)
    tr = pd.concat([
        high - low,
        (high - prev_close).abs(),
        (low  - prev_close).abs()
    ], axis=1).max(axis=1)

    # Directional Movement
    up_move   = high - high.shift(1)
    down_move = low.shift(1) - low

    plus_dm  = np.where((up_move > down_move) & (up_move > 0), up_move,  0.0)
    minus_dm = np.where((down_move > up_move) & (down_move > 0), down_move, 0.0)

    plus_dm  = pd.Series(plus_dm,  index=close.index)
    minus_dm = pd.Series(minus_dm, index=close.index)

    # Wilder smoothing (alpha = 1/period)
    atr_s    = tr.ewm(alpha=1/period, adjust=False, min_periods=period).mean()
    plus_s   = plus_dm.ewm(alpha=1/period, adjust=False, min_periods=period).mean()
    minus_s  = minus_dm.ewm(alpha=1/period, adjust=False, min_periods=period).mean()

    plus_di  = 100 * (plus_s  / atr_s.replace(0, 1e-9))
    minus_di = 100 * (minus_s / atr_s.replace(0, 1e-9))

    dx  = 100 * (plus_di - minus_di).abs() / (plus_di + minus_di + 1e-9)
    adx = dx.ewm(alpha=1/period, adjust=False, min_periods=period).mean()

    return adx, plus_di, minus_di


def compute_52w(close: pd.Series, high: pd.Series, low: pd.Series) -> Tuple[float, float]:
    """52-week high and low from available history (up to 252 trading days)."""
    window = min(252, len(close))
    h52 = high.tail(window).max()
    l52 = low.tail(window).min()
    return h52, l52


# COMMAND ----------

# ── CELL 7: DELIVERY ANALYSIS ────────────────────────────────────────────────

def analyze_delivery(df: pd.DataFrame) -> Dict:
    """
    Compute delivery pattern signals.

    Key insight:
      High delivery % on UP days = institutions buying and holding
      Low delivery % on DOWN days = retail noise, no real selling pressure
      Rising delivery % trend = accumulation building

    Returns dict with delivery metrics for scoring.
    """
    recent = df.tail(10).copy()

    # Delivery % by day type
    up_days   = recent[recent["is_bullish"] == True]
    down_days = recent[recent["is_bullish"] == False]

    avg_up   = up_days["deliv_per"].mean()   if len(up_days)   > 0 else None
    avg_down = down_days["deliv_per"].mean() if len(down_days) > 0 else None

    # 5-day delivery slope (is it rising?)
    last5 = df.tail(5)["deliv_per"].fillna(0)
    if len(last5) >= 3:
        slope = float(np.polyfit(range(len(last5)), last5.values, 1)[0])
    else:
        slope = 0.0

    return {
        "deliv_per_today":   float(df["deliv_per"].iloc[-1]) if df["deliv_per"].iloc[-1] else None,
        "deliv_up_day_avg":  float(avg_up)   if avg_up   is not None else None,
        "deliv_dn_day_avg":  float(avg_down) if avg_down is not None else None,
        "delivery_slope_5d": slope,
    }


# COMMAND ----------

# ── CELL 8: VCP DETECTION ────────────────────────────────────────────────────

def detect_vcp(df: pd.DataFrame, as_of_date: Optional[date] = None) -> Dict:
    """
    VCP detection on COMPLETED calendar weeks only.

    A week counts as completed when:
      (a) a later week already has trading data, OR
      (b) it is the latest week and its last session was a Friday, OR
      (c) it is the latest week, the calendar week is over (as_of is Saturday
          or later) and data reached at least Thursday (Friday holiday).
    The developing week is excluded.

    The weeks used must be CONSECUTIVE calendar weeks, each with >= 3 sessions.
    A missing/short week breaks the chain instead of being silently bridged.

    vcp_detected = last 3 completed weeks have strictly shrinking ranges.
    Returned week1 = latest completed week, week2 = one before, week3 = two before.
    """
    empty = {
        "vcp_detected": False,
        "vcp_week1_range_pct": None,
        "vcp_week2_range_pct": None,
        "vcp_week3_range_pct": None,
        "vcp_contraction_ratio": None,
    }
    required = ["trade_date", "high_price", "low_price", "close_price"]

    if df is None or df.empty or not all(c in df.columns for c in required):
        return empty
    if as_of_date is None:
        as_of_date = date.today()

    try:
        as_of = pd.Timestamp(as_of_date).normalize()

        data = df[required].copy()
        data["trade_date"] = pd.to_datetime(data["trade_date"], errors="coerce").dt.normalize()
        for c in ["high_price", "low_price", "close_price"]:
            data[c] = pd.to_numeric(data[c], errors="coerce")
        data = data.dropna(subset=required)
        data = data[
            (data["close_price"] > 0) & (data["low_price"] > 0)
            & (data["high_price"] >= data["low_price"])
            & (data["high_price"] >= data["close_price"])
            & (data["low_price"] <= data["close_price"])
        ]
        data = data[data["trade_date"] <= as_of]          # never look past the run date
        if data.empty:
            return empty

        data = (data.sort_values("trade_date")
                    .drop_duplicates("trade_date", keep="last")
                    .reset_index(drop=True))
        data["week_start"] = data["trade_date"].dt.to_period("W-SUN").dt.start_time

        weekly = (
            data.groupby("week_start")
                .agg(high=("high_price", "max"), low=("low_price", "min"),
                     close=("close_price", "last"), n_days=("trade_date", "nunique"),
                     last_trade_date=("trade_date", "max"))
                .reset_index()
                .sort_values("week_start")
                .tail(9)                                   # only recent weeks matter
                .reset_index(drop=True)
        )

        latest_ws = weekly["week_start"].iloc[-1]

        def is_complete(row) -> bool:
            if row["week_start"] < latest_ws:
                return True                                # (a) a later week has data
            last = row["last_trade_date"]
            if last.weekday() == 4:
                return True                                # (b) Friday session present
            week_over = as_of >= row["week_start"] + pd.Timedelta(days=5)
            return bool(week_over and last.weekday() >= 3) # (c) Friday holiday, week over

        weekly = weekly[weekly.apply(is_complete, axis=1)].reset_index(drop=True)
        if len(weekly) < 3:
            return empty

        # Trailing run of consecutive weeks with enough sessions (newest -> oldest)
        run = []
        for i in range(len(weekly) - 1, -1, -1):
            if weekly.at[i, "n_days"] < 3:
                break
            if run and (weekly.at[run[-1], "week_start"] - weekly.at[i, "week_start"]) != pd.Timedelta(days=7):
                break
            run.append(i)
            if len(run) == 4:
                break
        if len(run) < 3:
            return empty

        sel = weekly.loc[run[::-1]]                        # oldest -> newest
        ranges = ((sel["high"] - sel["low"]) / sel["close"] * 100).to_numpy(dtype=float)
        if not np.isfinite(ranges).all() or (ranges <= 0).any():
            return empty

        return {
            "vcp_detected": bool(ranges[-1] < ranges[-2] < ranges[-3]),
            "vcp_week1_range_pct": round(float(ranges[-1]), 3),
            "vcp_week2_range_pct": round(float(ranges[-2]), 3),
            "vcp_week3_range_pct": round(float(ranges[-3]), 3),
            "vcp_contraction_ratio": round(float(ranges[-3] / ranges[-1]), 2),
        }
    except Exception as e:
        print(f"⚠️ VCP detection failed: {e}")
        return empty

def count_tight_range_days(df: pd.DataFrame, threshold_pct: float = 1.5) -> int:
    """
    Count consecutive trailing days where day_range_pct < threshold_pct.
    Tight range = stock is coiling. More days = stronger coil.
    """
    recent = df["day_range_pct"].tail(10).values[::-1]  # Most recent first
    count = 0
    for r in recent:
        if r is not None and not np.isnan(r) and r < threshold_pct:
            count += 1
        else:
            break
    return count


# COMMAND ----------

# ── CELL 9: VOLUME PATTERN ANALYSIS ──────────────────────────────────────────

def analyze_volume(df: pd.DataFrame) -> Dict:
    """
    Volume pattern analysis for the 'big green, small red' signal.

    Logic:
      vol_ratio = today_volume / 20d_average_volume
      On bullish (green) candles → high vol_ratio = strong buying
      On bearish (red) candles  → low vol_ratio = weak selling
      bull_vol_avg / bear_vol_avg >> 1.0 = institutions accumulating
    """
    df = df.copy()
    df["vol_20d_avg"] = df["total_traded_qty"].rolling(VOL_MA_DAYS, min_periods=10).mean()
    df["vol_ratio"]   = df["total_traded_qty"] / df["vol_20d_avg"].replace(0, np.nan)

    recent = df.tail(20)

    bull_days = recent[recent["is_bullish"] == True]
    bear_days = recent[recent["is_bullish"] == False]

    bull_avg = float(bull_days["vol_ratio"].mean()) if len(bull_days) >= 2 else 1.0
    bear_avg = float(bear_days["vol_ratio"].mean()) if len(bear_days) >= 2 else 1.0

    # 5-day volume slope (negative = volume drying up in base)
    vol_5d   = df["total_traded_qty"].tail(5).values
    if len(vol_5d) >= 3:
        vol_slope = float(np.polyfit(range(len(vol_5d)), vol_5d, 1)[0])
    else:
        vol_slope = 0.0

    # Normalize slope by average volume so it's scale-independent
    avg_vol = df["total_traded_qty"].tail(20).mean()
    vol_slope_normalized = vol_slope / avg_vol if avg_vol > 0 else 0.0

    return {
        "vol_20d_avg":          int(df["vol_20d_avg"].iloc[-1]) if not pd.isna(df["vol_20d_avg"].iloc[-1]) else None,
        "vol_ratio_today":      float(df["vol_ratio"].iloc[-1])  if not pd.isna(df["vol_ratio"].iloc[-1])  else None,
        "vol_slope_5d":         vol_slope_normalized,
        "bull_vol_avg_ratio":   round(bull_avg, 3),
        "bear_vol_avg_ratio":   round(bear_avg, 3),
        "bull_bear_vol_ratio":  round(bull_avg / max(bear_avg, 0.01), 3),
    }


# COMMAND ----------

# ── CELL 10: SCORING FUNCTIONS ───────────────────────────────────────────────
# Each function returns integer score capped at its max.
# Scoring is intentionally deterministic: same input → same score.

def score_institutional_footprint(
    deliv_up_avg:       Optional[float],
    delivery_slope_5d:  float,
    bull_bear_vol_ratio: float,
    inst_buy_count:     int,
    unique_inst_buyers: int,
    has_block_deal:     bool,
    promoter_buying:    bool,
) -> int:
    """
    Institutional Footprint Score (0–35)

    Signal 1 (0–15): Delivery % on up-days
      • >70% → 15 pts  (strong institutional buying and holding)
      • >60% → 8 pts
      • >50% → 4 pts

    Signal 2 (0–8): Delivery trend direction
      • Rising >1%/day → 8 pts  (accumulation building)
      • Any rise       → 4 pts
      • Flat           → 1 pt

    Signal 3 (0–12): Bull/bear volume ratio
      • >2.0 → 12 pts  (institutions dominate on green days)
      • >1.5 → 7 pts
      • >1.2 → 3 pts

    Signal 4 (0–12): Bulk/block deal confirmation
      • 3+ distinct institutions → 12 pts
      • 2 buy deals             → 8 pts
      • 1 buy deal              → 4 pts
      • Block deal present      → +4 pts extra
      • Promoter buying         → +3 pts extra
    """
    score = 0

    # ── Signal 1: Delivery on up days ────────────────────────────────────────
    if deliv_up_avg is not None:
        if deliv_up_avg >= 70:   score += 15
        elif deliv_up_avg >= 60: score += 8
        elif deliv_up_avg >= 50: score += 4

    # ── Signal 2: Delivery slope ──────────────────────────────────────────────
    if delivery_slope_5d > 1.0:   score += 8
    elif delivery_slope_5d > 0:   score += 4
    elif delivery_slope_5d > -0.5: score += 1

    # ── Signal 3: Volume pattern ──────────────────────────────────────────────
    if bull_bear_vol_ratio >= 2.0:    score += 12
    elif bull_bear_vol_ratio >= 1.5:  score += 7
    elif bull_bear_vol_ratio >= 1.2:  score += 3

    # ── Signal 4: Bulk/block deals ────────────────────────────────────────────
    if unique_inst_buyers >= 3:   score += 12
    elif inst_buy_count >= 2:     score += 8
    elif inst_buy_count >= 1:     score += 4
    if has_block_deal:            score += 4
    if promoter_buying:           score += 3

    return min(score, 35)


VCP_FULL_CREDIT_RANGE_PCT = 3.5   # final-week range <= this  → 15 pts
VCP_MAX_FINAL_RANGE_PCT   = 5.0   # final-week range <= this  → 10 pts; above → no VCP credit


def score_price_action(
    vcp_detected:          bool,
    vcp_contraction_ratio: Optional[float],
    vcp_week1_range_pct:   Optional[float],
    tight_range_days:      int,
    pct_above_ema20:       Optional[float],
    pct_above_ema50:       Optional[float],
    ema20_above_ema50:     Optional[bool],
) -> int:
    """
    Price Action Score (0–30)

    Signal 1 (0–15): VCP — needs 3 contracting weeks AND a tight final week
                     AND price above EMA50 (uptrend). Missing data = no credit.
        final week <= 3.5% → 15 | <= 5.0% → 10 | wider → 0
    Signal 2 (0–10): Tight week WITHOUT VCP credit (no stacking), uptrend required
        < 1.0% → 10 | < 1.5% → 6 | < 2.5% → 3
    Signal 3 (0–5):  EMA relationship (unchanged)
    """
    score = 0
    w1 = vcp_week1_range_pct
    in_uptrend = pct_above_ema50 is not None and pct_above_ema50 > 0
    vcp_credit = False

    # ── Signal 1: VCP ─────────────────────────────────────────────────────────
    if vcp_detected and in_uptrend and w1 is not None and w1 <= VCP_MAX_FINAL_RANGE_PCT:
        score += 15 if w1 <= VCP_FULL_CREDIT_RANGE_PCT else 10
        vcp_credit = True

    # ── Signal 2: tight week (only if VCP gave no credit) ─────────────────────
    if not vcp_credit and in_uptrend and w1 is not None:
        if w1 < 1.0:    score += 10
        elif w1 < 1.5:  score += 6
        elif w1 < 2.5:  score += 3

    # ── Signal 3: EMA relationship ────────────────────────────────────────────
    if (pct_above_ema20 is not None and pct_above_ema50 is not None
            and ema20_above_ema50 is not None):
        in_pullback_zone = (-5 < pct_above_ema20 < 3) and pct_above_ema50 > 0
        above_both = pct_above_ema20 > 0 and pct_above_ema50 > 0 and ema20_above_ema50
        if in_pullback_zone:  score += 5
        elif above_both:      score += 3

    return min(score, 30)

def score_volume(
    vol_slope_5d:       float,
    bull_bear_vol_ratio: float,
    rsi_14:             Optional[float],
    macd_hist:          Optional[float],
) -> int:
    """
    Volume Pattern Score (0–20)

    Signal 1 (0–8): Volume drying up in consolidation
      • Slope negative (declining) → 8 pts (sellers exhausted)
      • Flat                       → 3 pts

    Signal 2 (0–8): Bull/bear vol ratio (shared with inst score logic)
      • >1.8 → 8 pts
      • >1.3 → 4 pts

    Signal 3 (0–4): RSI zone
      • 52–65 → 4 pts (ideal entry zone)
      • 50–52 or 65–68 → 2 pts
    """
    score = 0

    # ── Signal 1: Volume drying up ─────────────────────────────────────────────
    if vol_slope_5d < -0.05:   score += 8   # Clearly declining
    elif vol_slope_5d < 0:     score += 4   # Slightly declining
    elif vol_slope_5d < 0.05:  score += 2   # Flat (ok)

    # ── Signal 2: Vol ratio ───────────────────────────────────────────────────
    if bull_bear_vol_ratio >= 1.8:   score += 8
    elif bull_bear_vol_ratio >= 1.3: score += 4
    elif bull_bear_vol_ratio >= 1.1: score += 2

    # ── Signal 3: RSI zone ────────────────────────────────────────────────────
    if rsi_14 is not None:
        if 52 <= rsi_14 <= 65:   score += 4
        elif 50 <= rsi_14 < 52:  score += 2
        elif 65 < rsi_14 <= 68:  score += 2

    return min(score, 20)


def score_fundamentals(
    pe_ratio:       Optional[float],
    roe_pct:        Optional[float],
    roce_pct:       Optional[float],
    debt_equity:    Optional[float],
    pat_growth_pct: Optional[float],
) -> int:
    """
    Fundamental Score (0–15)

    PE (0–5):          <25 → 5 pts | <40 → 3 pts | ≥40 → 1 pt
    ROE (0–5):         >25% → 5 pts | >15% → 3 pts | >10% → 1 pt
    PAT growth (0–3):  >20% → 3 pts | >0% → 2 pts
    D/E (0–2):         <0.3 → 2 pts | <0.5 → 1 pt
    """
    score = 0

    if pe_ratio and pe_ratio > 0:
        if pe_ratio < 25:   score += 5
        elif pe_ratio < 40: score += 3
        else:               score += 1

    if roe_pct:
        if roe_pct > 25:   score += 5
        elif roe_pct > 15: score += 3
        elif roe_pct > 10: score += 1

    if pat_growth_pct is not None:
        if pat_growth_pct > 20:  score += 3
        elif pat_growth_pct > 0: score += 2

    if debt_equity is not None:
        if debt_equity < 0.3:   score += 2
        elif debt_equity < 0.5: score += 1

    return min(score, 15)


# COMMAND ----------

# ── CELL 11: DISQUALIFIER CHECKER ────────────────────────────────────────────
# Any one present → composite hard-capped at 0 → no signal possible

def check_disqualifiers(
    pe_ratio:        Optional[float],
    pat_growth_pct:  Optional[float],
    rsi_14:          Optional[float],
    pct_from_52w_low: Optional[float],
) -> Tuple[bool, str]:
    """
    Check mandatory disqualifiers.
    Returns (has_disqualifier: bool, reason: str)

    Disqualifiers (from your trading rules):
      ❌ PE negative or zero
      ❌ PAT growth negative (company losing money)
      ❌ RSI above 72 (overbought, bad entry)
      ❌ Extension from 52W low > 80% (CG Power lesson)

    Note: Open = High check happens at GTT time (not here).
    Gap down check also happens at GTT time.
    These are pre-signal disqualifiers on fundamentals + technicals.
    """
    if pe_ratio is not None and pe_ratio <= 0:
        return True, f"PE negative ({pe_ratio:.1f})"

    if pat_growth_pct is not None and pat_growth_pct < -5:
        return True, f"PAT growth negative ({pat_growth_pct:.1f}%)"

    if rsi_14 is not None and rsi_14 > 72:
        return True, f"RSI overbought ({rsi_14:.1f} > 72)"

    if pct_from_52w_low is not None and pct_from_52w_low > 80:
        return True, f"Extension danger zone ({pct_from_52w_low:.1f}% from 52W low)"

    return False, ""


# COMMAND ----------

# ── CELL 12: PER-STOCK COMPUTE FUNCTION ─────────────────────────────────────
# Main function: takes one stock's history → returns one result row

def compute_stock_indicators(
    symbol:      str,
    stock_df:    pd.DataFrame,
    bulk_row:    Optional[pd.Series],
    fund_row:    Optional[pd.Series],
    batch_id:    str,
    today:       date,
) -> Optional[dict]:
    """
    Full indicator + scoring pipeline for one stock.
    Returns a dict with all Silver fields, or None if insufficient data.
    """
    df = stock_df.sort_values("trade_date").copy()

    if len(df) < MIN_HISTORY_REQUIRED:
        return None   # Not enough history — skip, will have data next day

    close = df["close_price"]
    high  = df["high_price"]
    low   = df["low_price"]

    try:
        # ── Technical indicators ──────────────────────────────────────────────
        ema20 = compute_ema(close, EMA_SHORT)
        ema50 = compute_ema(close, EMA_MID)
        ema200 = compute_ema(close, EMA_LONG)
        rsi   = compute_rsi(close)
        macd_line, macd_sig, macd_hist = compute_macd(close)
        adx, plus_di, minus_di = compute_adx(high, low, close)
        h52, l52 = compute_52w(close, high, low)

        # Latest values (last row)
        def last(s): return float(s.iloc[-1]) if not pd.isna(s.iloc[-1]) else None

        close_now  = last(close)
        ema20_now  = last(ema20)
        ema50_now  = last(ema50)
        ema200_now = last(ema200)
        rsi_now    = last(rsi)
        adx_now    = last(adx)
        plus_di_now  = last(plus_di)
        minus_di_now = last(minus_di)
        macd_line_now = last(macd_line)
        macd_sig_now  = last(macd_sig)
        macd_hist_now = last(macd_hist)

        # EMA relationship
        pct_above_ema20   = ((close_now - ema20_now) / ema20_now * 100) if ema20_now else None
        pct_above_ema50   = ((close_now - ema50_now) / ema50_now * 100) if ema50_now else None
        ema20_above_ema50 = (ema20_now > ema50_now) if (ema20_now and ema50_now) else None

        # 52W
        pct_from_52w_high = ((close_now - h52) / h52 * 100) if h52 else None
        pct_from_52w_low  = ((close_now - l52) / l52 * 100) if l52 else None

        # ── Delivery analysis ─────────────────────────────────────────────────
        deliv = analyze_delivery(df)

        # ── Volume analysis ───────────────────────────────────────────────────
        vol   = analyze_volume(df)

        # ── VCP detection ─────────────────────────────────────────────────────
        vcp = detect_vcp(df, as_of_date=today)

        # Tight range days
        tight_days = count_tight_range_days(df)

        # ── Bulk/block deals ──────────────────────────────────────────────────
        inst_buy_count     = int(bulk_row["inst_buy_count"])     if bulk_row is not None else 0
        unique_inst_buyers = int(bulk_row["unique_inst_buyers"]) if bulk_row is not None else 0
        has_block_deal     = bool(bulk_row["has_block_deal"])    if bulk_row is not None else False
        promoter_buying    = bool(bulk_row["promoter_buying"])   if bulk_row is not None else False
        inst_buy_turnover  = float(bulk_row["inst_buy_turnover_cr"]) if bulk_row is not None else 0.0

        # ── Fundamentals ──────────────────────────────────────────────────────
        pe_ratio       = float(fund_row["pe_ratio"])       if fund_row is not None and pd.notna(fund_row.get("pe_ratio"))       else None
        roe_pct        = float(fund_row["roe_pct"])        if fund_row is not None and pd.notna(fund_row.get("roe_pct"))        else None
        roce_pct       = float(fund_row["roce_pct"])       if fund_row is not None and pd.notna(fund_row.get("roce_pct"))       else None
        debt_equity    = float(fund_row["debt_equity"])    if fund_row is not None and pd.notna(fund_row.get("debt_equity"))    else None
        pat_growth_pct = float(fund_row["pat_growth_pct"]) if fund_row is not None and pd.notna(fund_row.get("pat_growth_pct")) else None

        # ── Scores ────────────────────────────────────────────────────────────
        inst_score = score_institutional_footprint(
            deliv_up_avg       = deliv["deliv_up_day_avg"],
            delivery_slope_5d  = deliv["delivery_slope_5d"],
            bull_bear_vol_ratio = vol["bull_bear_vol_ratio"],
            inst_buy_count     = inst_buy_count,
            unique_inst_buyers = unique_inst_buyers,
            has_block_deal     = has_block_deal,
            promoter_buying    = promoter_buying,
        )

        pa_score = score_price_action(
            vcp_detected          = vcp["vcp_detected"],
            vcp_contraction_ratio = vcp["vcp_contraction_ratio"],
            vcp_week1_range_pct   = vcp["vcp_week1_range_pct"],
            tight_range_days      = tight_days,
            pct_above_ema20       = pct_above_ema20,
            pct_above_ema50       = pct_above_ema50,
            ema20_above_ema50     = ema20_above_ema50,
        )

        vol_score = score_volume(
            vol_slope_5d        = vol["vol_slope_5d"],
            bull_bear_vol_ratio = vol["bull_bear_vol_ratio"],
            rsi_14              = rsi_now,
            macd_hist           = macd_hist_now,
        )

        fund_score = score_fundamentals(
            pe_ratio       = pe_ratio,
            roe_pct        = roe_pct,
            roce_pct       = roce_pct,
            debt_equity    = debt_equity,
            pat_growth_pct = pat_growth_pct,
        )

        # ── Extra features (Supertrend / ADX direction / 5-day candle / RS) ──
        # A failure here must never drop the stock — fall back to neutral values.
        try:
            extra = compute_extra_features(df, nifty_close_by_date=NIFTY_CLOSE)
        except Exception as fe:
            print(f"   ⚠️  Extra features failed for {symbol}: {fe}")
            extra = {"supertrend_dir": 0, "adx_slope_3d": None, "week_pos_5d": None,
                     "rs_excess_20d": None, "extra_points": 0}

        # Floats (NaN when missing) so Spark can always infer column types
        def _f(x):
            return float(x) if x is not None else float("nan")

        extra_cols = {
            "supertrend_dir": int(extra["supertrend_dir"]),
            "adx_slope_3d":   _f(extra["adx_slope_3d"]),
            "week_pos_5d":    _f(extra["week_pos_5d"]),
            "rs_excess_20d":  _f(extra["rs_excess_20d"]),
            "extra_points":   int(extra["extra_points"]),
        }

        # ── Composite ─────────────────────────────────────────────────────────
        composite = inst_score + pa_score + vol_score + fund_score
        if APPLY_EXTRA_TO_COMPOSITE:
            composite = max(0, min(100, composite + extra_cols["extra_points"]))

        # ── Disqualifiers ─────────────────────────────────────────────────────
        has_disq, disq_reason = check_disqualifiers(
            pe_ratio       = pe_ratio,
            pat_growth_pct = pat_growth_pct,
            rsi_14         = rsi_now,
            pct_from_52w_low = pct_from_52w_low,
        )
        if has_disq:
            composite = 0   # Hard cap

        # ── Build result row ──────────────────────────────────────────────────
        latest = df.iloc[-1]
        return {
            "trade_date":       today,
            "symbol":           symbol,
            "close_price":      float(latest["close_price"]),
            "open_price":       float(latest["open_price"])  if pd.notna(latest["open_price"])  else None,
            "high_price":       float(latest["high_price"])  if pd.notna(latest["high_price"])  else None,
            "low_price":        float(latest["low_price"])   if pd.notna(latest["low_price"])   else None,
            "total_traded_qty": int(latest["total_traded_qty"]) if pd.notna(latest["total_traded_qty"]) else None,
            "ema_20":           ema20_now,
            "ema_50":           ema50_now,
            "ema_200":          ema200_now,
            "rsi_14":           rsi_now,
            "macd_line":        macd_line_now,
            "macd_signal":      macd_sig_now,
            "macd_hist":        macd_hist_now,
            "adx_14":           adx_now,
            "adx_plus_di":      plus_di_now,
            "adx_minus_di":     minus_di_now,
            "pct_above_ema20":  round(pct_above_ema20, 3)   if pct_above_ema20 is not None else None,
            "pct_above_ema50":  round(pct_above_ema50, 3)   if pct_above_ema50 is not None else None,
            "ema20_above_ema50": ema20_above_ema50,
            **vol,
            **deliv,
            **vcp,
            **extra_cols,                      # ← new columns now actually saved
            "tight_range_days":      tight_days,
            "inst_buy_count":        inst_buy_count,
            "unique_inst_buyers":    unique_inst_buyers,
            "has_block_deal":        has_block_deal,
            "promoter_buying":       promoter_buying,
            "inst_buy_turnover_cr":  round(inst_buy_turnover, 2),
            "pe_ratio":              pe_ratio,
            "roe_pct":               roe_pct,
            "roce_pct":              roce_pct,
            "debt_equity":           debt_equity,
            "pat_growth_pct":        pat_growth_pct,
            "high_52w":              float(h52) if h52 else None,
            "low_52w":               float(l52) if l52 else None,
            "pct_from_52w_high":     round(pct_from_52w_high, 2) if pct_from_52w_high is not None else None,
            "pct_from_52w_low":      round(pct_from_52w_low,  2) if pct_from_52w_low  is not None else None,
            "inst_score":            inst_score,
            "price_action_score":    pa_score,
            "volume_score":          vol_score,
            "fund_score":            fund_score,
            "composite_score":       composite,
            "has_disqualifier":      has_disq,
            "disqualifier_reason":   disq_reason,
            "days_of_history":       len(df),
            "_load_ts":              datetime.utcnow(),
            "_batch_id":             batch_id,
        }

    except Exception as e:
        print(f"   ⚠️  Error computing {symbol}: {e}")
        return None

# COMMAND ----------

# ── CELL 13: PROCESS ALL STOCKS ──────────────────────────────────────────────

def process_all_stocks(
    symbols:     List[str],
    batch_id:    str,
    today:       date,
) -> pd.DataFrame:
    """
    Run full indicator + scoring pipeline for all symbols.
    Uses groupby apply (driver-side pandas) — fine for 500 stocks × 65 days.

    Returns pandas DataFrame with one row per successfully computed stock.
    """
    print(f"\n📊 Loading Bronze data...")

    bhav_df = load_bronze_history(symbols)
    bulk_df = load_bulk_deals_summary(symbols)
    fund_df = load_fundamental_cache()

    # Index bulk and fund data by symbol for fast lookup
    bulk_idx = (
        bulk_df.set_index("symbol")
        if len(bulk_df) > 0
        else pd.DataFrame()
    )

    fund_idx = (
        fund_df.set_index("symbol")
        if len(fund_df) > 0
        else pd.DataFrame()
    )

    print(f"\n⚙️  Computing indicators for {len(symbols)} symbols...")

    results = []
    skipped = 0
    errors  = 0

    for i, symbol in enumerate(symbols, 1):

        stock_df = bhav_df[
            bhav_df["symbol"] == symbol
        ]

        if len(stock_df) == 0:
            skipped += 1
            continue

        bulk_row = (
            bulk_idx.loc[symbol]
            if symbol in bulk_idx.index
            else None
        )

        fund_row = (
            fund_idx.loc[symbol]
            if symbol in fund_idx.index
            else None
        )

        row = compute_stock_indicators(
            symbol,
            stock_df,
            bulk_row,
            fund_row,
            batch_id,
            today
        )

        if row:
            results.append(row)
        else:
            skipped += 1

        if i % 50 == 0:
            print(
                f"   [{i}/{len(symbols)}] processed... "
                f"{len(results)} ok, {skipped} skipped"
            )

    print(
        f"\n✅ Complete: "
        f"{len(results)} computed | "
        f"{skipped} skipped | "
        f"{errors} errors"
    )

    return (
        pd.DataFrame(results)
        if results
        else pd.DataFrame()
    )


def write_indicators_to_silver(
    pdf: pd.DataFrame,
    today: date
):
    """
    Write computed indicators to Silver Unity Catalog Delta table.
    Idempotent: replaces today's partition on re-run.
    """

    if len(pdf) == 0:
        print("⚠️  No results to write.")
        return 0

    # ── Pandas → Spark ────────────────────────────────────────────────────────
    sdf = spark.createDataFrame(pdf)

    sdf = sdf.withColumn(
        "trade_date",
        F.to_date(
            F.col("trade_date").cast("string")
        )
    )

    rows = sdf.count()

    # ── Delete existing partition for today ───────────────────────────────────
    # Unity Catalog managed table — use table name, NOT physical path.

    if spark.catalog.tableExists(INDICATORS_TABLE):

        dt = DeltaTable.forName(
            spark,
            INDICATORS_TABLE
        )

        existing = spark.sql(
            f"""
            SELECT COUNT(*) AS n
            FROM {INDICATORS_TABLE}
            WHERE trade_date = '{today}'
            """
        ).collect()[0]["n"]

        if existing > 0:

            print(
                f"   🔄 Replacing "
                f"{existing} existing indicator rows "
                f"for {today}"
            )

            dt.delete(
                F.col("trade_date")
                == F.lit(str(today)).cast(DateType())
            )

    # ── Write to Unity Catalog managed Delta table ────────────────────────────
    sdf.write \
        .format("delta") \
        .mode("append") \
        .option("mergeSchema", "true") \
        .saveAsTable(INDICATORS_TABLE)

    print(
        f"✅ Written {rows} indicator rows "
        f"for {today}"
    )

    return rows

# COMMAND ----------

# ── CELL 14: OBSERVATION LIST MANAGER ────────────────────────────────────────
# Tracks which stocks are in the "being watched" phase.
# Stateful: reads existing list, updates it, writes back.

def update_observation_list(today: date, results_pdf: pd.DataFrame):
    """
    Update the observation list based on today's scoring results.

    Logic:
    1. Load current ACTIVE observation entries from Delta
    2. For each ACTIVE entry:
       a. Update score from today's results
       b. If composite >= 65 → mark SIGNALED (Gold picks this up)
       c. If days > 30      → mark EXPIRED
       d. If price dropped > 5% from entry → mark INVALIDATED
    3. From today's results, find NEW stocks with inst_score >= 18
       that are NOT already in observation → ADD them
    4. Write back the full updated list

    The observation list is a MERGE operation (not replace-all).
    """

    if len(results_pdf) == 0:
        print("⚠️  No results — skipping observation list update")
        return

    print(f"\n📋 Updating observation list for {today}...")

    results_idx = results_pdf.set_index("symbol")

    # ── Load current active observations ──────────────────────────────────────
    try:
        active_pdf = spark.sql(
            f"""
            SELECT *
            FROM {OBSERVATION_TABLE}
            WHERE status = 'ACTIVE'
            """
        ).toPandas()

        print(
            f"   Current active: "
            f"{len(active_pdf)} stocks"
        )

    except Exception:
        active_pdf = pd.DataFrame()
        print(
            "   No existing observation list "
            "(first run)"
        )

    # ── Process existing observations ─────────────────────────────────────────
    updated_rows = []

    for _, obs in active_pdf.iterrows():

        sym = obs["symbol"]

        if sym not in results_idx.index:

            # Not in today's scan
            # (delisted? bronze missing?)
            obs["days_in_observation"] = (
                today - obs["first_observed_date"]
            ).days

            obs["last_updated_date"] = today

            updated_rows.append(dict(obs))

            continue

        today_row = results_idx.loc[sym]

        current_score = int(
            today_row["composite_score"]
        )

        current_close = float(
            today_row["close_price"]
        )

        entry_price = float(
            obs["entry_price"]
        )

        days_in_obs = (
            today - obs["first_observed_date"]
        ).days

        price_drop_pct = (
            (current_close - entry_price)
            / entry_price
            * 100
        )

        # ── Determine new status ─────────────────────────────────────────────
        new_status = "ACTIVE"
        inval_reason = ""

        if (
            current_score >= SIGNAL_THRESHOLD
            and not today_row["has_disqualifier"]
        ):
            new_status = "SIGNALED"

            inval_reason = (
                f"Composite score {current_score} "
                f"reached threshold on {today}"
            )

        elif days_in_obs > OBSERVATION_MAX_DAYS:

            new_status = "EXPIRED"

            inval_reason = (
                f"30 days elapsed with no signal "
                f"(score stayed at {current_score})"
            )

        elif price_drop_pct < -OBSERVATION_INVALIDATE_DROP:

            new_status = "INVALIDATED"

            inval_reason = (
                f"Price dropped {price_drop_pct:.1f}% "
                f"from entry ₹{entry_price:.2f}"
            )

        updated_rows.append({
            **dict(obs),

            "days_in_observation":
                days_in_obs,

            "current_composite_score":
                current_score,

            "current_inst_score":
                int(today_row["inst_score"]),

            "current_pa_score":
                int(today_row["price_action_score"]),

            "current_vol_score":
                int(today_row["volume_score"]),

            "status":
                new_status,

            "signal_date":
                today
                if new_status == "SIGNALED"
                else obs.get("signal_date"),

            "invalidation_reason":
                inval_reason
                if new_status != "ACTIVE"
                else "",

            "last_updated_date":
                today,

            "_load_ts":
                datetime.utcnow(),
        })

    # ── Add NEW stocks entering observation ───────────────────────────────────
    already_tracked = (
        set(active_pdf["symbol"].tolist())
        if len(active_pdf) > 0
        else set()
    )

    new_candidates = results_pdf[
        (results_pdf["inst_score"] >= OBSERVATION_ENTRY_THRESHOLD)
        &
        (~results_pdf["has_disqualifier"])
        &
        (~results_pdf["symbol"].isin(already_tracked))
    ]

    added_count = 0

    for _, row in new_candidates.iterrows():
        score      = int(row["composite_score"])
        disq       = bool(row["has_disqualifier"])
        is_signal  = score >= SIGNAL_THRESHOLD and not disq

        updated_rows.append({
        "symbol":                  row["symbol"],
        "first_observed_date":     today,
        "entry_price":             float(row["close_price"]),
        "days_in_observation":     0,
        "current_composite_score": score,
        "current_inst_score":      int(row["inst_score"]),
        "current_pa_score":        int(row["price_action_score"]),
        "current_vol_score":       int(row["volume_score"]),
        "status":                  "SIGNALED" if is_signal else "ACTIVE",
        "signal_date":             today if is_signal else None,
        "invalidation_reason":     "",
        "last_updated_date":       today,
        "_load_ts":                datetime.utcnow(),
        })

        if is_signal:
            #added_count -= 1   # will re-count below
            print(f"   ⚡ {row['symbol']} enters observation already SIGNALED "
                f"(score={score})")

        added_count += 1

    print(
        f"   New stocks added to observation: "
        f"{added_count}"
    )

    signaled = sum(
        1
        for r in updated_rows
        if r["status"] == "SIGNALED"
    )

    expired = sum(
        1
        for r in updated_rows
        if r["status"] in ("EXPIRED", "INVALIDATED")
    )

    still_active = sum(
        1
        for r in updated_rows
        if r["status"] == "ACTIVE"
    )

    print(
        f"   Signaled today: {signaled} | "
        f"Expired/Invalidated: {expired} | "
        f"Still active: {still_active}"
    )

    if not updated_rows:
        print(
            "   Nothing to write to observation list"
        )
        return

    # ── Write back ────────────────────────────────────────────────────────────
    # Observation list is small, so full overwrite is intentional.
    # Unity Catalog managed table — no physical path.

    obs_pdf = pd.DataFrame(updated_rows)

    obs_sdf = spark.createDataFrame(obs_pdf)

    obs_sdf = (
        obs_sdf
        .withColumn(
            "first_observed_date",
            F.to_date(
                F.col("first_observed_date").cast("string")
            )
        )
        .withColumn(
            "last_updated_date",
            F.to_date(
                F.col("last_updated_date").cast("string")
            )
        )
    )

    obs_sdf.write \
        .format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable(OBSERVATION_TABLE)

    print(
        f"✅ Observation list updated: "
        f"{len(updated_rows)} total entries"
    )


def print_observation_summary():
    """Quick view of current observation list state."""

    print("\n📋 OBSERVATION LIST STATUS")

    spark.sql(
        f"""
        SELECT
            status,
            COUNT(*) AS count,
            ROUND(
                AVG(current_composite_score), 1
            ) AS avg_score,
            ROUND(
                AVG(days_in_observation), 1
            ) AS avg_days
        FROM {OBSERVATION_TABLE}
        GROUP BY status
        ORDER BY status
        """
    ).show()

    print(
        "Top active (by composite score):"
    )

    spark.sql(
        f"""
        SELECT
            symbol,
            days_in_observation,
            current_inst_score AS inst,
            current_pa_score AS pa,
            current_vol_score AS vol,
            current_composite_score AS total
        FROM {OBSERVATION_TABLE}
        WHERE status = 'ACTIVE'
        ORDER BY current_composite_score DESC
        LIMIT 10
        """
    ).show()

# COMMAND ----------

# DBTITLE 1,CELL 15: DAILY SILVER ORCHESTRATOR
# ── CELL 15: DAILY SILVER ORCHESTRATOR ───────────────────────────────────────

def run_daily_silver(run_date=None):          # ← CHANGED: optional date parameter
    """
    Daily Silver run entry point.
    Schedule: 18:00 IST (45 min after bulk deals job finishes)

    run_date: date or 'YYYY-MM-DD' string. Default None = today (scheduled-job behaviour).
              Pass a date to run Silver for a past trading day, e.g. a weekend run
              for Friday:  run_daily_silver(date(2026, 11, 6))
    """
    import pytz
    # ── CHANGED: use run_date if given, otherwise today ───────────────────────
    if run_date is None:
        today = date.today()
    elif isinstance(run_date, str):
        today = date.fromisoformat(run_date)
    else:
        today = run_date

    ist     = pytz.timezone("Asia/Kolkata")
    now_ist = datetime.now(ist)

    print(f"{'='*60}")
    print(f"🥈 SILVER LAYER — {today} ({now_ist.strftime('%H:%M IST')})")
    print(f"{'='*60}")

    # Only run on trading days
    if today.weekday() >= 5:
        print("📆 Weekend. Silver skipping.")
        return

    # ── FIX: skip dates with no bhavcopy data (holiday or failed load) ──────
    # Data-driven holiday handling: if Bronze has no EQ rows for this date,
    # don't compute indicators against stale data.
    _n = spark.sql(f"""
        SELECT COUNT(*) AS c
        FROM {BHAVCOPY_TABLE}
        WHERE trade_date = '{today}'
        AND   series = 'EQ'
    """).collect()[0]["c"]
    if _n == 0:
        print("📭 No bhavcopy for this date (holiday or load failed). Skipping.")
        return

    batch_id = f"silver_{today.strftime('%Y%m%d')}_{now_ist.strftime('%H%M')}"

    # ── Step 1: Load universe ─────────────────────────────────────────────────
    print("\n[1/4] Loading Nifty 500 universe...")
    symbols = load_nifty500_symbols()

    # ── Step 2: Compute all indicators ───────────────────────────────────────
    print("\n[2/4] Computing indicators + scores...")
    results_pdf = process_all_stocks(symbols, batch_id, today)

    # ── Step 3: Write to Silver Delta ─────────────────────────────────────────
    print("\n[3/4] Writing to Silver Delta...")
    write_indicators_to_silver(results_pdf, today)

    # ── Step 4: Update observation list ──────────────────────────────────────
    print("\n[4/4] Updating observation list...")
    update_observation_list(today, results_pdf)

    # ── Summary ───────────────────────────────────────────────────────────────
    print(f"\n{'='*60}")
    print(f"✅ SILVER COMPLETE — {today}")
    print(f"{'='*60}")

    if len(results_pdf) > 0:
        print(f"\n📊 Score distribution today:")
        score_summary = results_pdf.groupby(
            pd.cut(results_pdf["composite_score"],
                   bins=[0,49,64,79,100],
                   labels=["<50 Skip","50–64 Watch","65–79 Buy","80+ Strong"])
        ).size()
        print(score_summary.to_string())

    print(f"\nStocks entering observation (inst_score ≥ {OBSERVATION_ENTRY_THRESHOLD}):")
    new_obs = results_pdf[
        results_pdf["inst_score"] >= OBSERVATION_ENTRY_THRESHOLD
    ][["symbol","inst_score","price_action_score","volume_score","composite_score"]]
    print(new_obs.sort_values("composite_score", ascending=False).head(15).to_string())

    print(f"\nSignals ready for Gold (composite ≥ {SIGNAL_THRESHOLD}):")
    signals = results_pdf[
        (results_pdf["composite_score"] >= SIGNAL_THRESHOLD) &
        (~results_pdf["has_disqualifier"])
    ][["symbol","inst_score","price_action_score","volume_score","composite_score","disqualifier_reason"]]
    if len(signals) > 0:
        print(signals.sort_values("composite_score", ascending=False).to_string())
    else:
        print("   None today — NO TRADE signal")

    print_observation_summary()

# COMMAND ----------

# ── CELL 16: QUALITY CHECKS ──────────────────────────────────────────────────

def run_silver_quality_check(check_date: date = None):
    """Validate Silver output data quality."""
    if check_date is None:
        check_date = spark.sql(
            f"SELECT MAX(trade_date) AS d FROM {INDICATORS_TABLE}"
        ).collect()[0]["d"]

    print(f"\n🔍 Silver Quality Check — {check_date}")
    print(f"{'─'*50}")

    stats = spark.sql(f"""
        SELECT
            COUNT(*)                                        AS total_stocks,
            SUM(CASE WHEN composite_score > 100 THEN 1 ELSE 0 END) AS score_over_100,
            SUM(CASE WHEN composite_score < 0   THEN 1 ELSE 0 END) AS score_under_0,
            SUM(CASE WHEN inst_score > 35       THEN 1 ELSE 0 END) AS inst_over_35,
            SUM(CASE WHEN price_action_score > 30 THEN 1 ELSE 0 END) AS pa_over_30,
            SUM(CASE WHEN rsi_14 > 100          THEN 1 ELSE 0 END) AS bad_rsi,
            SUM(CASE WHEN close_price <= 0      THEN 1 ELSE 0 END) AS zero_price,
            ROUND(AVG(composite_score), 1)                  AS avg_composite,
            ROUND(AVG(inst_score), 1)                       AS avg_inst,
            SUM(CASE WHEN has_disqualifier THEN 1 ELSE 0 END) AS disqualified,
            SUM(CASE WHEN composite_score >= 65 AND NOT has_disqualifier
                     THEN 1 ELSE 0 END)                     AS signals_today
        FROM {INDICATORS_TABLE}
        WHERE trade_date = '{check_date}'
    """).collect()[0]

    all_ok = True
    def chk(name, val, ok_fn, critical=True):
        nonlocal all_ok
        ok = ok_fn(val) if val is not None else True
        icon = "✅" if ok else ("❌" if critical else "⚠️ ")
        if critical and not ok: all_ok = False
        print(f"   {icon} {name:<35}: {val}")

    chk("Total stocks computed",     stats["total_stocks"],   lambda x: x >= 400, True)
    chk("Composite score > 100",     stats["score_over_100"], lambda x: x == 0,   True)
    chk("Composite score < 0",       stats["score_under_0"],  lambda x: x == 0,   True)
    chk("Inst score > 35",           stats["inst_over_35"],   lambda x: x == 0,   True)
    chk("PA score > 30",             stats["pa_over_30"],     lambda x: x == 0,   True)
    chk("Invalid RSI values",        stats["bad_rsi"],        lambda x: x == 0,   True)
    chk("Zero close prices",         stats["zero_price"],     lambda x: x == 0,   True)
    chk("Avg composite score",       stats["avg_composite"],  lambda x: 10 < x < 70, False)
    chk("BUY signals today",         stats["signals_today"],  lambda x: x >= 0,   False)

    print(f"{'─'*50}")
    print("✅ Quality OK" if all_ok else "❌ Quality ISSUES found — check before Gold")
    return all_ok


# COMMAND ----------

# ── CELL 17: MAIN E

# ── CELL 17: MAIN EXECUTION ──────────────────────────────────────────────────

#run_daily_silver()
# 1) Confirm Friday's data is actually in Bronze
spark.sql(f"""
    SELECT MAX(trade_date) AS latest_bronze_date
    FROM {BHAVCOPY_TABLE}
    WHERE series = 'EQ'
""").show()

# 2) Run Silver for Friday (6 Nov 2026)
results = run_daily_silver(date(2026, 11, 12))
run_silver_quality_check()

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     symbol,
# MAGIC     composite_score,
# MAGIC     inst_score,
# MAGIC     price_action_score,
# MAGIC     volume_score,
# MAGIC     has_disqualifier,
# MAGIC     *
# MAGIC FROM silver_swing.stock_indicators
# MAGIC WHERE trade_date = '2026-11-06'
# MAGIC   AND composite_score >= 65
# MAGIC ORDER BY composite_score DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COALESCE(f.scrape_status, 'NO_CACHE_ROW') AS scrape_status, COUNT(*) AS stocks,
# MAGIC        concat_ws(', ', slice(collect_list(i.symbol), 1, 12)) AS sample_symbols
# MAGIC FROM silver_swing.stock_indicators i
# MAGIC LEFT JOIN silver_swing.fundamental_cache f ON f.symbol = i.symbol AND f.is_latest = true
# MAGIC WHERE i.trade_date = '2026-11-12' AND i.pe_ratio IS NULL
# MAGIC GROUP BY 1;
# MAGIC