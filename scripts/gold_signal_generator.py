# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# ============================================================
# NOTEBOOK  : gold_signal_generator
# LAYER     : Gold (signals + performance tracking)
# PURPOSE   : Read SIGNALED stocks from Silver observation list
#             → compute trade plan (entry/SL/targets/position)
#             → write daily signals
#             → auto-track historical signal outcomes
#
# READS FROM:
#   silver_swing.observation_list   (SIGNALED entries from today)
#   silver_swing.stock_indicators   (full indicator set for SL calc)
#   bronze_swing.nse_bhavcopy       (price history for SL detection)
#
# WRITES TO:
#   gold_swing.daily_signals        (today's full trade plan)
#   gold_swing.signal_history       (every signal ever — permanent log)
#   gold_swing.signal_performance   (auto-evaluated outcomes per signal)
#
# SCHEDULE  : Daily at 18:30 IST (30 min after Silver finishes)
# AUTHOR    : Chandu | GPI Swing Trading System
# VERSION   : 1.0
# ============================================================

# COMMAND ----------

import numpy as np
import pandas as pd
import uuid                    # ← add this line
from datetime import datetime, date, timedelta
from typing import Optional, Tuple, Dict, List

from pyspark.sql import functions as F, Row
from pyspark.sql.types import *
from delta.tables import DeltaTable

# COMMAND ----------

# DBTITLE 1,CELL 1: CONFIGURATION
# ── CELL 1: CONFIGURATION ────────────────────────────────────────────────────
#
# Unity Catalog managed tables.
# No DBFS / physical storage paths are required.
#
# Gold layer:
#   - daily_signals       → today's actionable signals
#   - signal_history      → historical signals
#   - signal_performance  → forward performance evaluation
#


# ── Database / Schema names ──────────────────────────────────────────────────

DB_BRONZE = "bronze_swing"
DB_SILVER = "silver_swing"
DB_GOLD   = "gold_swing"


# ── Bronze tables ─────────────────────────────────────────────────────────────

BHAVCOPY_TABLE = (
    f"{DB_BRONZE}.nse_bhavcopy"
)


# ── Silver tables ─────────────────────────────────────────────────────────────

INDICATORS_TABLE = (
    f"{DB_SILVER}.stock_indicators"
)

OBSERVATION_TABLE = (
    f"{DB_SILVER}.observation_list"
)


# ── Gold tables ────────────────────────────────────────────────────────────────

SIGNALS_TABLE = (
    f"{DB_GOLD}.daily_signals"
)

HISTORY_TABLE = (
    f"{DB_GOLD}.signal_history"
)

PERFORMANCE_TABLE = (
    f"{DB_GOLD}.signal_performance"
)


# ── Trade plan parameters ─────────────────────────────────────────────────────
#
# Stop-loss: ATR-based (SL = entry_mid − SL_ATR_MULT × ATR(ATR_PERIOD)).
# Zone SL caps are gone — a single volatility gate (MAX_SL_PCT) replaces
# them. See compute_stop_loss for details.
#

ATR_PERIOD  = 14      # ATR lookback in trading days
SL_ATR_MULT = 1.5     # stop distance in ATRs

SL_STRUCTURE = "ATR"  # "ATR" (pure) | "ATR_SWING" (wider of ATR stop
                      #  and swing low − 0.25×ATR)

MIN_SL_PCT = 0.5      # degenerate-ATR guard (stop never tighter than this)
MAX_SL_PCT = 8.0      # volatility gate (stop never wider than this → skip)


# ── Targets ───────────────────────────────────────────────────────────────────

# Targets are R-multiples of risk (risk = entry − SL) so they scale with
# each stock's ATR.  With SL = 1.5×ATR:  T1 1.8R = 2.7×ATR, T2 3R = 4.5×ATR,
# T3 5R = 7.5×ATR.  Keeps MIN_RR_T1 = 1.8 satisfied by construction.

TARGET_R_T1 = 1.8     # T1 = entry + 1.8 × risk → sell 50%
TARGET_R_T2 = 3.0     # T2 = entry + 3 × risk   → sell rest
TARGET_R_T3 = 5.0     # T3 = entry + 5 × risk   → trail


# ── Alert / trailing levels ───────────────────────────────────────────────────

BREAKEVEN_PCT = 30.0
PARTIAL_EXIT_PCT = 75.0


# ── Minimum acceptable R:R ────────────────────────────────────────────────────

MIN_RR_T1 = 1.8


# ── Position sizes (INR) by extension zone ────────────────────────────────────

POSITION_SIZES = {
    "FRESH":    10000,
    "NORMAL":   10000,
    "EXTENDED": 7500,
    "DANGER":   5000,
}


# ── Swing-low lookback ────────────────────────────────────────────────────────

SWING_LOW_LOOKBACK = 20


# ── Performance evaluation windows ────────────────────────────────────────────

PERFORMANCE_WINDOWS = [7, 14, 21, 30]


# ── Configuration check ───────────────────────────────────────────────────────

print("✅ Gold configuration loaded")
print()

print("📦 Bronze tables:")
print(f"   Bhavcopy       : {BHAVCOPY_TABLE}")

print()

print("📦 Silver tables:")
print(f"   Indicators     : {INDICATORS_TABLE}")
print(f"   Observation    : {OBSERVATION_TABLE}")

print()

print("📦 Gold tables:")
print(f"   Daily signals  : {SIGNALS_TABLE}")
print(f"   Signal history : {HISTORY_TABLE}")
print(f"   Performance    : {PERFORMANCE_TABLE}")

print()

print("📊 Trade parameters:")
print(f"   Minimum R:R T1 : {MIN_RR_T1}")
print(f"   ATR stop       : {SL_ATR_MULT}x ATR({ATR_PERIOD}), structure {SL_STRUCTURE}")
print(f"   Targets (R)    : T1 {TARGET_R_T1}R / T2 {TARGET_R_T2}R / T3 {TARGET_R_T3}R")
print(f"   SL bounds      : min {MIN_SL_PCT}% / max {MAX_SL_PCT}% (volatility gate)")
print(f"   Performance    : {PERFORMANCE_WINDOWS} days")

# COMMAND ----------

# ── CELL 2: DELTA SCHEMA SETUP ───────────────────────────────────────────────

def setup_gold_schemas():
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB_GOLD}")

    # ── daily_signals: today's full trade plans ───────────────────────────────
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {SIGNALS_TABLE} (

            -- ── Identity ────────────────────────────────────────────────────
            signal_date     DATE        NOT NULL COMMENT 'Date signal was generated (partition)',
            symbol          STRING      NOT NULL,
            signal_type     STRING      COMMENT 'STRONG_BUY / BUY',

            -- ── Score breakdown ──────────────────────────────────────────────
            composite_score INTEGER,
            inst_score      INTEGER,
            pa_score        INTEGER,
            vol_score       INTEGER,
            fund_score      INTEGER,
            days_in_obs     INTEGER     COMMENT 'Days in observation before signal',

            -- ── Extension zone ────────────────────────────────────────────────
            pct_from_52w_low    DOUBLE  COMMENT 'Extension from 52W low',
            extension_zone      STRING  COMMENT 'FRESH / NORMAL / EXTENDED / DANGER',

            -- ── Trade plan ───────────────────────────────────────────────────
            cmp             DOUBLE      COMMENT 'Close price at signal date',
            entry_low       DOUBLE      COMMENT 'Entry range lower bound',
            entry_high      DOUBLE      COMMENT 'Entry range upper bound (limit)',
            entry_mid       DOUBLE      COMMENT 'Mid-point entry reference',

            sl              DOUBLE      COMMENT 'Stop loss price',
            sl_pct          DOUBLE      COMMENT 'SL % below entry_mid',
            sl_type         STRING      COMMENT 'SWING_LOW / FIXED_PCT',

            t1              DOUBLE      COMMENT 'Target 1 (+8%) → sell 50%',
            t2              DOUBLE      COMMENT 'Target 2 (+15%) → sell rest',
            t3              DOUBLE      COMMENT 'Target 3 (+25%) → trail',

            rr_t1           DOUBLE      COMMENT 'Risk:Reward at T1',
            rr_t2           DOUBLE      COMMENT 'Risk:Reward at T2',

            -- ── Alert prices (for GTT / phone alarms) ─────────────────────────
            alert_breakeven  DOUBLE     COMMENT 'Price to move SL to entry (30% of T1)',
            alert_partial    DOUBLE     COMMENT 'Price to sell 50% (75% of T1)',

            -- ── Position sizing ───────────────────────────────────────────────
            capital_allocated DOUBLE    COMMENT 'INR to deploy',
            shares          INTEGER     COMMENT 'Quantity to buy',
            max_risk_inr    DOUBLE      COMMENT 'Max loss if SL hit',
            max_risk_pct    DOUBLE      COMMENT 'Risk % of capital allocated',

            -- ── Key signal reasons (top 3) ────────────────────────────────────
            reason_1        STRING,
            reason_2        STRING,
            reason_3        STRING,

            -- ── Indicator snapshot ────────────────────────────────────────────
            rsi_14          DOUBLE,
            adx_14          DOUBLE,
            vcp_detected    BOOLEAN,
            deliv_up_avg    DOUBLE,
            bull_bear_ratio DOUBLE,
            ema20_above_ema50 BOOLEAN,

            -- ── Audit ─────────────────────────────────────────────────────────
            _load_ts        TIMESTAMP,
            _batch_id       STRING
        )
        USING DELTA
        PARTITIONED BY (signal_date)
        
        COMMENT 'Gold — daily trade signals with full plan'
        TBLPROPERTIES ('delta.autoOptimize.optimizeWrite' = 'true')
    """)
    print(f"✅ Table: {SIGNALS_TABLE}")

    # ── signal_history: permanent log of every signal ────────────────────────
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {HISTORY_TABLE} (
            signal_id       STRING      NOT NULL COMMENT 'UUID for each signal',
            signal_date     DATE        NOT NULL,
            symbol          STRING      NOT NULL,
            signal_type     STRING,
            composite_score INTEGER,
            entry_mid       DOUBLE,
            sl              DOUBLE,
            t1              DOUBLE,
            t2              DOUBLE,
            t3              DOUBLE,
            rr_t1           DOUBLE,
            capital_allocated DOUBLE,
            shares          INTEGER,
            extension_zone  STRING,
            _load_ts        TIMESTAMP
        )
        USING DELTA
        
        COMMENT 'Gold — permanent log of all signals ever generated'
        TBLPROPERTIES ('delta.autoOptimize.optimizeWrite' = 'true')
    """)
    print(f"✅ Table: {HISTORY_TABLE}")

    # ── signal_performance: auto-tracked outcomes ──────────────────────────────
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {PERFORMANCE_TABLE} (
            signal_id           STRING      NOT NULL,
            symbol              STRING      NOT NULL,
            signal_date         DATE        NOT NULL,
            signal_type         STRING,
            entry_mid           DOUBLE,
            sl                  DOUBLE,
            t1                  DOUBLE,
            t2                  DOUBLE,
            capital_allocated   DOUBLE,
            shares              INTEGER,

            -- ── Outcome ───────────────────────────────────────────────────────
            outcome             STRING
                                COMMENT 'OPEN / HIT_T1 / HIT_T2 / STOPPED_OUT / EXPIRED',
            outcome_date        DATE,
            exit_price          DOUBLE      COMMENT 'Price at outcome event',
            pnl_inr             DOUBLE      COMMENT 'Profit/loss in INR',
            pnl_pct             DOUBLE      COMMENT 'Return %',
            days_held           INTEGER,

            -- ── Price tracking at evaluation windows ──────────────────────────
            price_7d            DOUBLE      COMMENT 'Close price 7 days after signal',
            price_14d           DOUBLE,
            price_21d           DOUBLE,
            price_30d           DOUBLE,
            return_7d_pct       DOUBLE,
            return_14d_pct      DOUBLE,
            return_21d_pct      DOUBLE,
            return_30d_pct      DOUBLE,

            -- ── Audit ─────────────────────────────────────────────────────────
            last_evaluated_date DATE,
            _load_ts            TIMESTAMP
        )
        USING DELTA
        
        COMMENT 'Gold — auto-tracked signal performance outcomes'
        TBLPROPERTIES ('delta.autoOptimize.optimizeWrite' = 'true')
    """)
    print(f"✅ Table: {PERFORMANCE_TABLE}")
    print("\n✅ Gold schema setup complete.")

setup_gold_schemas()

# COMMAND ----------

# ── CELL 3: EXTENSION ZONE CLASSIFIER ────────────────────────────────────────

def get_extension_zone(pct_from_52w_low: Optional[float]) -> str:
    """Classify stock's extension from 52W low (from your trading rules)."""
    if pct_from_52w_low is None:
        return "NORMAL"   # Default if data unavailable
    if pct_from_52w_low <= 40:
        return "FRESH"
    elif pct_from_52w_low <= 60:
        return "NORMAL"
    elif pct_from_52w_low <= 80:
        return "EXTENDED"
    else:
        return "DANGER"

# COMMAND ----------

# DBTITLE 1,CELL 4: ATR + STOP LOSS CALCULATOR
# ── CELL 4: STOP LOSS CALCULATOR ─────────────────────────────────────────────

def compute_atr(
    history_df: pd.DataFrame,
    period:     int = None,
) -> Optional[float]:
    """
    Average True Range over the last `period` trading days.

    True range = max(high − low,
                     |high − prev close|,
                     |low  − prev close|)
    Simple mean of the last `period` TRs — deterministic.

    Returns None when there isn't enough history to compute TRs.
    """
    if period is None:
        period = ATR_PERIOD

    df = (
        history_df
        .sort_values("trade_date")
        .tail(period + 1)
    )

    if len(df) < 2:
        return None

    highs  = df["high_price"].values
    lows   = df["low_price"].values
    closes = df["close_price"].values

    trs = []
    for i in range(1, len(df)):
        tr = max(
            highs[i] - lows[i],
            abs(highs[i] - closes[i - 1]),
            abs(lows[i]  - closes[i - 1]),
        )
        trs.append(tr)

    atr = sum(trs) / len(trs) if trs else 0.0

    return float(atr) if atr > 0 else None


def compute_stop_loss(
    history_df:      pd.DataFrame,
    entry_price:     float,
    extension_zone:  str,
) -> Tuple[Optional[float], str]:
    """
    ATR-based stop (replaces the swing-low / zone-cap logic).

    SL = entry − SL_ATR_MULT × ATR(ATR_PERIOD)
         ATR is the daily noise floor — the stop can never sit inside
         the stock's normal range (the old 1.5% floor stopped
         SUNDARMFIN out on an ordinary day's move).

    SL_STRUCTURE options (config cell):
      "ATR"       → pure ATR stop
      "ATR_SWING" → the WIDER of the ATR stop and
                    (recent swing low − 0.25 × ATR), so the stop
                    also sits outside chart structure

    Zone SL caps are gone — the caller applies a single
    volatility gate (MAX_SL_PCT).

    Returns: (sl_price, sl_type) — (None, "NO_DATA") when ATR
    can't be computed; caller skips the stock.
    """
    atr = compute_atr(history_df)

    if atr is None:
        return None, "NO_DATA"

    atr_stop = entry_price - SL_ATR_MULT * atr
    sl_price = atr_stop
    sl_type  = f"ATR_{SL_ATR_MULT}X"

    # ── Optional structural blend ──────────────────────────────────────
    if SL_STRUCTURE == "ATR_SWING":
        recent = history_df.tail(SWING_LOW_LOOKBACK)
        lows   = recent["low_price"].values

        swing_lows = [
            lows[i]
            for i in range(1, len(lows) - 1)
            if pd.notna(lows[i])
            and lows[i] < lows[i - 1]
            and lows[i] < lows[i + 1]
        ]

        if swing_lows:
            struct_stop = max(swing_lows) - 0.25 * atr
            if struct_stop < atr_stop:          # wider → respect structure
                sl_price = struct_stop
                sl_type  = "ATR_SWING"

    # ── Degenerate-ATR guard (never tighter than MIN_SL_PCT) ─────────
    min_sl_price = entry_price * (1 - MIN_SL_PCT / 100)
    if sl_price > min_sl_price:
        sl_price = min_sl_price
        sl_type  = f"FLOOR_{MIN_SL_PCT}PCT"

    return round(sl_price, 2), sl_type


# COMMAND ----------

# DBTITLE 1,CELL 5: TARGET + POSITION CALCULATOR
# ── CELL 5: TARGET + POSITION CALCULATOR ─────────────────────────────────────

def compute_targets(entry: float, sl: float) -> Dict:
    """
    Compute T1/T2/T3 and alert prices as R-multiples of risk
    (risk = entry − SL), so each stock's targets scale with its ATR.

    Trading rules:
      T1 = entry + 1.8 × risk → sell 50%
      T2 = entry + 3.0 × risk → sell remaining
      T3 = entry + 5.0 × risk → trail if big volume confirms

    With SL = 1.5 × ATR this scales to volatility:
      calm stock (ATR ~1%) → SL 1.5%,  T1 2.7%,  T2 4.5%,  T3 7.5%
      avg stock  (ATR ~2%) → SL 3%,    T1 5.4%,  T2 9%,    T3 15%
      wild stock (ATR ~4%) → SL 6%,    T1 10.8%, T2 18%,  T3 30%

    Alert prices (formulas unchanged — auto-adapt to the ATR-scaled T1):
      Breakeven alert = 30% of T1 distance → move SL to entry
      Partial exit alert = 75% of T1 distance → sell 50% immediately (Sanduma lesson)
    """
    risk = entry - sl
    if risk <= 0:
        risk = entry * 0.01   # degenerate guard — filtered out upstream anyway

    t1 = round(entry + TARGET_R_T1 * risk, 2)
    t2 = round(entry + TARGET_R_T2 * risk, 2)
    t3 = round(entry + TARGET_R_T3 * risk, 2)

    reward_t1 = t1 - entry
    reward_t2 = t2 - entry

    rr_t1 = round(reward_t1 / risk, 2) if risk > 0 else 0
    rr_t2 = round(reward_t2 / risk, 2) if risk > 0 else 0

    # Alert prices
    t1_distance      = t1 - entry
    alert_breakeven  = round(entry + t1_distance * (BREAKEVEN_PCT / 100),  2)
    alert_partial    = round(entry + t1_distance * (PARTIAL_EXIT_PCT / 100), 2)

    return {
        "t1":             t1,
        "t2":             t2,
        "t3":             t3,
        "rr_t1":          rr_t1,
        "rr_t2":          rr_t2,
        "alert_breakeven": alert_breakeven,
        "alert_partial":   alert_partial,
    }


def compute_position(entry: float, sl: float, extension_zone: str) -> Dict:
    """
    Position size based on extension zone.
    Shares = floor(capital / entry_price).
    Minimum 4 shares required (from your trading rules).
    """
    capital  = POSITION_SIZES[extension_zone]
    shares   = int(capital // entry)   # floor division

    actual_deployed = shares * entry
    if shares < 1 or actual_deployed < 2000:
      return {"capital_allocated": capital, "shares": shares,
              "max_risk_inr": 0, "max_risk_pct": 0, "skip": True}

    actual_capital = shares * entry
    max_risk_inr   = round(shares * (entry - sl), 2)
    max_risk_pct   = round(max_risk_inr / actual_capital * 100, 2)

    return {
        "capital_allocated": round(actual_capital, 2),
        "shares":            shares,
        "max_risk_inr":      max_risk_inr,
        "max_risk_pct":      max_risk_pct,
        "skip":              False,
    }


# COMMAND ----------

# ── CELL 6: SIGNAL REASON BUILDER ────────────────────────────────────────────

def build_top_reasons(ind: dict) -> Tuple[str, str, str]:
    """
    Build the top 3 reasons this signal was generated.
    These go into the trade plan for quick reference.
    """
    reasons = []

    # VCP is the strongest price action signal
    if ind.get("vcp_detected"):
        w1 = ind.get("vcp_week1_range_pct")
        w3 = ind.get("vcp_week3_range_pct")
        reasons.append(
            f"VCP: {w3:.1f}% → {w1:.1f}% weekly range (contracting)"
            if w1 and w3 else "VCP: 3 contracting weekly ranges detected"
        )

    # Institutional delivery signal
    du = ind.get("deliv_up_day_avg")
    if du and du > 60:
        reasons.append(f"Delivery {du:.0f}% on up-days (smart money holding)")

    # Bulk deal confirmation
    inst_cnt = ind.get("inst_buy_count", 0)
    buyers   = ind.get("unique_inst_buyers", 0)
    if buyers >= 2:
        reasons.append(f"{buyers} institutions buying (bulk/block deals last 14d)")
    elif inst_cnt >= 1:
        reasons.append("Institutional bulk deal confirmed in last 14 days")

    # Volume pattern
    bbr = ind.get("bull_bear_vol_ratio", 1.0)
    if bbr and bbr > 1.8:
        reasons.append(f"Bull/bear volume ratio {bbr:.1f}x (accumulation pattern)")

    # RSI in sweet zone
    rsi = ind.get("rsi_14")
    if rsi and 52 <= rsi <= 65:
        reasons.append(f"RSI {rsi:.0f} — ideal entry zone (not overbought)")

    # ADX trend strength
    adx = ind.get("adx_14")
    if adx and adx > 25:
        reasons.append(f"ADX {adx:.0f} > 25 — strong trend confirmed")

    # Tight range
    tr = ind.get("tight_range_days", 0)
    if tr and tr >= 3:
        reasons.append(f"{tr} consecutive days tight range (<1.5%) — coiling")

    # Promoter buying
    if ind.get("promoter_buying"):
        reasons.append("Promoter buying (filed with BSE/NSE)")

    # Pad to 3
    while len(reasons) < 3:
        reasons.append("")

    return reasons[0], reasons[1], reasons[2]


# COMMAND ----------

# DBTITLE 1,CELL 7: GENERATE SIGNAL FOR ONE STOCK
# ── CELL 7: GENERATE SIGNAL FOR ONE STOCK ────────────────────────────────────

def generate_signal(
    symbol:       str,
    obs_row:      pd.Series,
    ind_row:      pd.Series,
    history_df:   pd.DataFrame,
    batch_id:     str,
    today:        date,
) -> Optional[dict]:
    """
    Build full trade plan for one signaled stock.

    Returns dict ready for Delta write, or None if R:R too low.
    """
    cmp             = float(ind_row["close_price"])
    composite       = int(ind_row["composite_score"])
    pct_from_52w_low = ind_row.get("pct_from_52w_low")
    zone            = get_extension_zone(
        float(pct_from_52w_low) if pd.notna(pct_from_52w_low) else None
    )

    # Signal type
    signal_type = "STRONG_BUY" if composite >= 80 else "BUY"

    # ── Entry range ───────────────────────────────────────────────────────────
    # Entry = CMP with a small upward buffer (GTT trigger just above close)
    entry_low  = round(cmp * 1.001, 2)   # 0.1% above CMP
    entry_mid  = round(cmp * 1.003, 2)   # 0.3% above CMP
    entry_high = round(cmp * 1.005, 2)   # 0.5% above CMP (GTT limit)

    # ── Stop Loss ─────────────────────────────────────────────────────────────
    sl, sl_type = compute_stop_loss(history_df, entry_mid, zone)

    if sl is None:
        print(f"   ⏭  {symbol}: insufficient price history for ATR — skipped")
        return None

    sl_pct = round((entry_mid - sl) / entry_mid * 100, 2)

    # ── Volatility gate (replaces per-zone SL caps) ──────────────
    if sl_pct > MAX_SL_PCT:
        print(
            f"   ⏭  {symbol}: ATR stop needs {sl_pct}% "
            f"(> {MAX_SL_PCT}%) — too volatile, skipped"
        )
        return None

    # ── Targets + alerts ─────────────────────────────────────────────────────
    tgt = compute_targets(entry_mid, sl)

    # ── R:R filter ────────────────────────────────────────────────────────────
    if tgt["rr_t1"] < MIN_RR_T1:
        print(f"   ⏭  {symbol}: R:R {tgt['rr_t1']:.1f} < {MIN_RR_T1} minimum — skipped")
        return None

    # ── Position sizing ───────────────────────────────────────────────────────
    pos = compute_position(entry_mid, sl, zone)
    if pos["skip"]:
        print(f"   ⏭  {symbol}: Only {pos['shares']} shares at ₹{entry_mid} — too few")
        return None

    # ── Reasons ───────────────────────────────────────────────────────────────
    r1, r2, r3 = build_top_reasons(ind_row.to_dict())

    print(f"   ✅ {symbol}: {signal_type} | score={composite} | "
          f"entry=₹{entry_mid} | SL=₹{sl} ({sl_pct}%) | "
          f"T1=₹{tgt['t1']} | R:R={tgt['rr_t1']} | "
          f"zone={zone} | ₹{pos['capital_allocated']:.0f} × {pos['shares']} shares")

    return {
        "signal_date":        today,
        "symbol":             symbol,
        "signal_type":        signal_type,
        "composite_score":    composite,
        "inst_score":         int(ind_row.get("inst_score", 0)),
        "pa_score":           int(ind_row.get("price_action_score", 0)),
        "vol_score":          int(ind_row.get("volume_score", 0)),
        "fund_score":         int(ind_row.get("fund_score", 0)),
        "days_in_obs":        int(obs_row.get("days_in_observation", 0)),
        "pct_from_52w_low":   float(pct_from_52w_low) if pd.notna(pct_from_52w_low) else None,
        "extension_zone":     zone,
        "cmp":                cmp,
        "entry_low":          entry_low,
        "entry_high":         entry_high,
        "entry_mid":          entry_mid,
        "sl":                 sl,
        "sl_pct":             sl_pct,
        "sl_type":            sl_type,
        "t1":                 tgt["t1"],
        "t2":                 tgt["t2"],
        "t3":                 tgt["t3"],
        "rr_t1":              tgt["rr_t1"],
        "rr_t2":              tgt["rr_t2"],
        "alert_breakeven":    tgt["alert_breakeven"],
        "alert_partial":      tgt["alert_partial"],
        "capital_allocated":  pos["capital_allocated"],
        "shares":             pos["shares"],
        "max_risk_inr":       pos["max_risk_inr"],
        "max_risk_pct":       pos["max_risk_pct"],
        "reason_1":           r1,
        "reason_2":           r2,
        "reason_3":           r3,
        "rsi_14":             float(ind_row.get("rsi_14", 0)) or None,
        "adx_14":             float(ind_row.get("adx_14", 0)) or None,
        "vcp_detected":       bool(ind_row.get("vcp_detected", False)),
        "deliv_up_avg":       float(ind_row.get("deliv_up_day_avg", 0)) or None,
        "bull_bear_ratio":    float(ind_row.get("bull_bear_vol_ratio", 0)) or None,
        "ema20_above_ema50":  bool(ind_row.get("ema20_above_ema50", False)),
        "_load_ts":           datetime.utcnow(),
        "_batch_id":          batch_id,
    }


# COMMAND ----------

# DBTITLE 1,CELL 8: MAIN SIGNAL GENERATION
# ── CELL 8: MAIN SIGNAL GENERATION ──────────────────────────────────────────

def run_signal_generation(today: date, batch_id: str) -> List[dict]:
    """
    Load SIGNALED stocks from observation list.
    Generate trade plan for each. Write to gold tables.
    """
    print(f"\n[1/3] Loading SIGNALED stocks from observation list...")

    # All stocks that reached composite >= 65 today
    signaled = spark.sql(f"""
        SELECT o.symbol, o.days_in_observation, o.entry_price AS obs_entry_price,
               i.composite_score, i.inst_score, i.price_action_score,
               i.volume_score, i.fund_score, i.close_price,
               i.pct_from_52w_low, i.rsi_14, i.adx_14,
               i.vcp_detected, i.deliv_up_day_avg, i.bull_bear_vol_ratio,
               i.ema20_above_ema50, i.tight_range_days,
               i.inst_buy_count, i.unique_inst_buyers, i.promoter_buying,
               i.vcp_week1_range_pct, i.vcp_week3_range_pct,
               i.has_disqualifier, i.disqualifier_reason
        FROM {OBSERVATION_TABLE} o
        JOIN {INDICATORS_TABLE}  i
          ON o.symbol         = i.symbol
         AND i.trade_date     = '{today}'
        WHERE o.status        = 'SIGNALED'
        AND   o.signal_date   = '{today}'
        AND   NOT i.has_disqualifier
    """).toPandas()

    if len(signaled) == 0:
        print("   ℹ️  No signals today. System output: NO TRADE TODAY.")
        return []

    # ── FIX: never re-signal stocks with an already-open position ──────────
    # The observation list drops yesterday's SIGNALED rows, so a stock still
    # scoring ≥ 65 would otherwise be re-signaled (and re-bought) every day.
    try:
        open_syms = {
            r["symbol"]
            for r in spark.sql(f"""
                SELECT DISTINCT symbol
                FROM {PERFORMANCE_TABLE}
                WHERE outcome = 'OPEN'
                AND   signal_date < '{today}'
            """).collect()
        }
    except Exception:
        open_syms = set()   # performance table doesn't exist yet

    n_before = len(signaled)
    signaled = signaled[
        ~signaled["symbol"].isin(open_syms)
    ].reset_index(drop=True)

    if len(signaled) == 0:
        print(
            f"   ℹ️  Nothing new: {n_before} signaled stock(s) "
            f"already have open positions."
        )
        return []

    if n_before > len(signaled):
        print(
            f"   ⏭  Skipped {n_before - len(signaled)} already-open "
            f"position(s) — no re-signaling."
        )

    print(f"   {len(signaled)} stocks signaled. Generating trade plans...")

    # Load 60-day price history for SL calculation
    sym_list = "', '".join(signaled["symbol"].tolist())
    history_sdf = spark.sql(f"""
        SELECT symbol, trade_date, open_price, high_price,
               low_price, close_price, total_traded_qty
        FROM {BHAVCOPY_TABLE}
        WHERE symbol IN ('{sym_list}')
        AND   series     = 'EQ'
        AND   trade_date >= DATE_SUB(DATE '{today}', 45)
        AND   trade_date <= DATE '{today}'
        ORDER BY symbol, trade_date
    """)
    history_pdf = history_sdf.toPandas()
    history_pdf["trade_date"] = pd.to_datetime(history_pdf["trade_date"]).dt.date

    print(f"\n[2/3] Computing trade plans...")
    signals  = []
    history_rows = []
    perf_rows    = []

    ind_idx = signaled.set_index("symbol")

    for _, obs_row in signaled.iterrows():
        symbol   = obs_row["symbol"]
        ind_row  = ind_idx.loc[symbol]
        hist_df  = history_pdf[history_pdf["symbol"] == symbol]

        signal = generate_signal(symbol, obs_row, ind_row, hist_df, batch_id, today)

        if signal is None:
            continue

        signals.append(signal)

        # Add to permanent history log
        signal_id = str(uuid.uuid4())
        history_rows.append({
            "signal_id":      signal_id,
            "signal_date":    today,
            "symbol":         symbol,
            "signal_type":    signal["signal_type"],
            "composite_score": signal["composite_score"],
            "entry_mid":      signal["entry_mid"],
            "sl":             signal["sl"],
            "t1":             signal["t1"],
            "t2":             signal["t2"],
            "t3":             signal["t3"],
            "rr_t1":          signal["rr_t1"],
            "capital_allocated": signal["capital_allocated"],
            "shares":         signal["shares"],
            "extension_zone": signal["extension_zone"],
            "_load_ts":       datetime.utcnow(),
        })

        # Add to performance tracker as OPEN
        perf_rows.append({
            "signal_id":         signal_id,
            "symbol":            symbol,
            "signal_date":       today,
            "signal_type":       signal["signal_type"],
            "entry_mid":         signal["entry_mid"],
            "sl":                signal["sl"],
            "t1":                signal["t1"],
            "t2":                signal["t2"],
            "capital_allocated": signal["capital_allocated"],
            "shares":            signal["shares"],
            "outcome":           "OPEN",
            "outcome_date":      None,
            "exit_price":        None,
            "pnl_inr":           None,
            "pnl_pct":           None,
            "days_held":         None,
            "price_7d":          None,
            "price_14d":         None,
            "price_21d":         None,
            "price_30d":         None,
            "return_7d_pct":     None,
            "return_14d_pct":    None,
            "return_21d_pct":    None,
            "return_30d_pct":    None,
            "last_evaluated_date": today,
            "_load_ts":          datetime.utcnow(),
        })

    print(f"\n[3/3] Writing {len(signals)} signals to Gold Delta tables...")
    _write_gold_tables(signals, history_rows, perf_rows, today)

    return signals

def _write_gold_tables(
    signals:      List[dict],
    history_rows: List[dict],
    perf_rows:    List[dict],
    today:        date,
):
    """
    Write Gold outputs to Unity Catalog managed Delta tables.

    Idempotent behavior:
      - Daily signals: replace today's signal_date rows
      - History: replace today's rows, then append
      - Performance: replace today's rows, then append

    No DBFS / physical paths are used.
    """

    # ── FIX 4: idempotent re-runs — delete today's rows before appending ──────
    # History / performance use plain append below, so re-running the same
    # day would duplicate rows. Delete today's rows first; ignore errors on
    # the very first run when the tables don't exist yet.
    for tbl in (HISTORY_TABLE, PERFORMANCE_TABLE):
        try:
            spark.sql(f"DELETE FROM {tbl} WHERE signal_date = '{today}'")
        except Exception:
            pass   # table doesn't exist yet on the very first run

    date_str = str(today)

    def to_delta(
        rows,
        table,
        partition_col=None,
    ):
        if not rows:
            return

        pdf = pd.DataFrame(rows)
        sdf = spark.createDataFrame(pdf)

        # ── Normalize date columns ────────────────────────────────────────────
        for col in [
            "signal_date",
            "outcome_date",
            "last_evaluated_date",
        ]:
            if col in sdf.columns:
                sdf = sdf.withColumn(
                    col,
                    F.to_date(
                        F.col(col).cast("string")
                    )
                )

        # ── Table already exists ─────────────────────────────────────────────
        if spark.catalog.tableExists(table):

            # Clean today's existing rows before re-write
            # Only for partitioned / date-based tables.
            if partition_col:

                DeltaTable.forName(
                    spark,
                    table
                ).delete(
                    F.col(partition_col)
                    == F.lit(date_str).cast(DateType())
                )

            # Append new rows
            sdf.write \
                .format("delta") \
                .mode("append") \
                .saveAsTable(table)

        # ── First-ever write ──────────────────────────────────────────────────
        else:

            if partition_col:

                sdf.write \
                    .format("delta") \
                    .mode("overwrite") \
                    .partitionBy(partition_col) \
                    .option("overwriteSchema", "true") \
                    .saveAsTable(table)

            else:

                sdf.write \
                    .format("delta") \
                    .mode("overwrite") \
                    .option("overwriteSchema", "true") \
                    .saveAsTable(table)

    # ── Write each Gold table ─────────────────────────────────────────────────

    to_delta(
        signals,
        SIGNALS_TABLE,
        "signal_date"
    )

    to_delta(
        history_rows,
        HISTORY_TABLE
    )

    to_delta(
        perf_rows,
        PERFORMANCE_TABLE
    )

    print("   ✅ Gold tables written")

# COMMAND ----------

# DBTITLE 1,CELL 9: PERFORMANCE AUTO-TRACKER
# ── CELL 9: PERFORMANCE AUTO-TRACKER ─────────────────────────────────────────
# Runs daily. Evaluates outcome of all OPEN signals automatically.
# This is what builds your win rate over time.
#
# Unity Catalog managed table:
#   gold_swing.signal_performance
#
# No DBFS / physical storage path is used.


def update_signal_performance(today: date):
    """
    For every OPEN signal, check if:
      - SL was hit (Low of any day since signal ≤ SL) → STOPPED_OUT
      - T1 was hit (High of any day since signal ≥ T1) → HIT_T1
      - 30 days elapsed with neither → EXPIRED
      - Update price at 7/14/21/30 day marks

    Uses OHLC daily data to detect hits.

    Ambiguity (SL and T1 hit same day)
    → STOPPED_OUT (conservative).
    """

    print(
        f"\n📊 Updating signal performance for {today}..."
    )

    # ── Load all OPEN signals ─────────────────────────────────────────────────
    try:
        open_signals = spark.sql(
            f"""
            SELECT *
            FROM {PERFORMANCE_TABLE}
            WHERE outcome = 'OPEN'
            """
        ).toPandas()

    except Exception:
        print("   No OPEN signals yet.")
        return

    if len(open_signals) == 0:
        print("   No OPEN signals to evaluate.")
        return

    print(
        f"   Evaluating "
        f"{len(open_signals)} open signals..."
    )

    # ── Load price history ────────────────────────────────────────────────────
    sym_list = "', '".join(
        open_signals["symbol"]
        .unique()
        .tolist()
    )

    # ── FIX 1: price window anchored to the earliest OPEN signal ─────────────
    # A fixed 35-day lookback from CURRENT_DATE() misses price history for
    # signals older than 35 days. Anchor the window to the oldest open signal.
    min_sig = str(open_signals["signal_date"].min())[:10]

    price_data = spark.sql(
        f"""
        SELECT
            symbol,
            trade_date,
            high_price,
            low_price,
            close_price
        FROM {BHAVCOPY_TABLE}
        WHERE symbol IN ('{sym_list}')
        AND   series = 'EQ'
        AND   trade_date > '{min_sig}'
        ORDER BY symbol, trade_date
        """
    ).toPandas()

    price_data["trade_date"] = (
        pd.to_datetime(
            price_data["trade_date"]
        ).dt.date
    )

    # ── Evaluate each open signal ─────────────────────────────────────────────
    updates = []

    for _, sig in open_signals.iterrows():

        symbol = sig["symbol"]

        signal_date = sig["signal_date"]

        if isinstance(signal_date, str):
            signal_date = date.fromisoformat(
                signal_date
            )

        entry = float(sig["entry_mid"])
        sl    = float(sig["sl"])
        t1    = float(sig["t1"])
        t2    = float(sig["t2"])

        days_since = (
            today - signal_date
        ).days

        # ── Price history after signal date ───────────────────────────────────
        sym_prices = price_data[
            (price_data["symbol"] == symbol)
            &
            (price_data["trade_date"] > signal_date)
        ].sort_values("trade_date")

        # ── FIX 2: never evaluate beyond 30 calendar days ──────────────────────
        # EXPIRED signals exit at the day-30 close, so hit detection must
        # stop there too (no SL/T1/T2 hits can be counted after day 30).
        sym_prices = sym_prices[
            sym_prices["trade_date"]
            <= signal_date + timedelta(days=30)
        ]

        outcome      = "OPEN"
        outcome_date = None
        exit_price   = None
        pnl_inr      = None
        pnl_pct      = None
        days_held    = None

        # ── Price at evaluation windows ───────────────────────────────────────
        price_at = {}

        for window in PERFORMANCE_WINDOWS:

            target_date = (
                signal_date
                + timedelta(days=window)
            )

            on_date = sym_prices[
                sym_prices["trade_date"]
                <= target_date
            ]

            price_at[window] = (
                float(
                    on_date["close_price"].iloc[-1]
                )
                if len(on_date) > 0
                else None
            )

        # ── Scan forward day-by-day ───────────────────────────────────────────
        for _, day in sym_prices.iterrows():

            d_low = float(day["low_price"])
            d_high = float(day["high_price"])
            d_date = day["trade_date"]

            sl_hit = d_low <= sl
            t2_hit = d_high >= t2
            t1_hit = d_high >= t1

            # ── Stop loss has priority ────────────────────────────────────────
            if sl_hit:

                outcome = "STOPPED_OUT"
                outcome_date = d_date
                exit_price = sl
                days_held = (
                    d_date - signal_date
                ).days

                shares = int(
                    sig.get("shares", 1)
                )

                pnl_inr = round(
                    shares * (exit_price - entry),
                    2
                )

                pnl_pct = round(
                    (exit_price - entry)
                    / entry
                    * 100,
                    2
                )

                break

            # ── T2 hit ───────────────────────────────────────────────────────
            elif t2_hit:

                outcome = "HIT_T2"
                outcome_date = d_date
                exit_price = t2
                days_held = (
                    d_date - signal_date
                ).days

                shares = int(
                    sig.get("shares", 1)
                )

                pnl_inr = round(
                    shares * (exit_price - entry),
                    2
                )

                pnl_pct = round(
                    (exit_price - entry)
                    / entry
                    * 100,
                    2
                )

                break

            # ── T1 hit ───────────────────────────────────────────────────────
            elif t1_hit:

                outcome = "HIT_T1"
                outcome_date = d_date
                exit_price = t1
                days_held = (
                    d_date - signal_date
                ).days

                shares = int(
                    sig.get("shares", 1)
                )

                # 50% position exits at T1
                pnl_inr = round(
                    shares
                    * (exit_price - entry)
                    * 0.5,
                    2
                )

                # ATR targets: actual T1 return of THIS signal,
                # not a global fixed percentage
                pnl_pct = round(
                    (t1 - entry)
                    / entry
                    * 100,
                    2
                )

                # Do not break.
                # Continue tracking for T2.
                # Existing logic preserved.

        # ── 30-day expiry ─────────────────────────────────────────────────────
        if (
            outcome == "OPEN"
            and days_since > 30
        ):

            outcome = "EXPIRED"
            outcome_date = today

            last_price = (
                float(
                    sym_prices[
                        "close_price"
                    ].iloc[-1]
                )
                if len(sym_prices) > 0
                else entry
            )

            exit_price = last_price

            shares = int(
                sig.get("shares", 1)
            )

            pnl_inr = round(
                shares
                * (exit_price - entry),
                2
            )

            pnl_pct = round(
                (exit_price - entry)
                / entry
                * 100,
                2
            )

            days_held = days_since

        # ── Return percentage helper ──────────────────────────────────────────
        def ret_pct(p):

            return (
                round(
                    (p - entry)
                    / entry
                    * 100,
                    2
                )
                if p is not None
                else None
            )

        # ── Build updated performance row ─────────────────────────────────────
        updates.append({

            **sig.to_dict(),

            "outcome":
                outcome,

            "outcome_date":
                outcome_date,

            "exit_price":
                exit_price,

            "pnl_inr":
                pnl_inr,

            "pnl_pct":
                pnl_pct,

            "days_held":
                days_held,

            "price_7d":
                price_at.get(7),

            "price_14d":
                price_at.get(14),

            "price_21d":
                price_at.get(21),

            "price_30d":
                price_at.get(30),

            "return_7d_pct":
                ret_pct(price_at.get(7)),

            "return_14d_pct":
                ret_pct(price_at.get(14)),

            "return_21d_pct":
                ret_pct(price_at.get(21)),

            "return_30d_pct":
                ret_pct(price_at.get(30)),

            "last_evaluated_date":
                today,

            "_load_ts":
                datetime.utcnow(),
        })

    # ── Write updated performance rows ────────────────────────────────────────
    #
    # Unity Catalog managed table. Rows are MERGEd into the existing
    # table (FIX 3 below) — never overwritten.

    pdf = pd.DataFrame(updates)

    sdf = spark.createDataFrame(pdf)

    for col in [
        "signal_date",
        "outcome_date",
        "last_evaluated_date",
    ]:
        if col in sdf.columns:

            sdf = sdf.withColumn(
                col,
                F.to_date(
                    F.col(col).cast("string")
                )
            )

    # ── FIX 3a: cast all-null (VOID) columns to the table's types ────────────
    # When every evaluated signal leaves a column empty (e.g. price_7d for
    # a signal younger than 7 days), pandas stores None and Spark infers
    # NullType, which the MERGE cannot assign to the table's numeric
    # columns (DATATYPE_MISMATCH: cannot cast ... to VOID). Cast those
    # columns to the existing table types before the MERGE.
    target_types = {
        f.name: f.dataType
        for f in spark.table(PERFORMANCE_TABLE).schema.fields
    }
    for fld in sdf.schema.fields:
        if (
            isinstance(fld.dataType, NullType)
            and fld.name in target_types
        ):
            sdf = sdf.withColumn(
                fld.name,
                F.col(fld.name).cast(target_types[fld.name])
            )

    # ── FIX 3: MERGE updates instead of full-table overwrite ─────────────────
    # The previous .write mode("overwrite") replaced the ENTIRE performance
    # table with only the rows evaluated in this run — every closed signal
    # not re-evaluated (already closed, so no longer OPEN) was silently
    # deleted. MERGE touches only the matching signal_ids, so closed
    # history is preserved and win-rate numbers stay correct.
    sdf.createOrReplaceTempView("perf_updates")

    spark.sql(f"""
        MERGE INTO {PERFORMANCE_TABLE} t
        USING perf_updates s
        ON t.signal_id = s.signal_id
        WHEN MATCHED THEN UPDATE SET *
    """)

    # ── Summary ───────────────────────────────────────────────────────────────
    closed = [
        u
        for u in updates
        if u["outcome"] != "OPEN"
    ]

    if closed:

        wins = sum(
            1
            for u in closed
            if u["outcome"]
            in ("HIT_T1", "HIT_T2")
        )

        losses = sum(
            1
            for u in closed
            if u["outcome"] == "STOPPED_OUT"
        )

        total = len(closed)

        print(
            f"   Closed signals — "
            f"W: {wins} | "
            f"L: {losses} | "
            f"Expired: {total - wins - losses}"
        )

        if total > 0:

            print(
                f"   Win rate: "
                f"{wins / total * 100:.0f}% "
                f"({wins}/{total})"
            )

    print(
        f"   ✅ Performance table updated: "
        f"{len(updates)} rows"
    )

# COMMAND ----------

# DBTITLE 1,CELL 10: SIGNAL REPORT
# ── CELL 10: SIGNAL REPORT ───────────────────────────────────────────────────
# Human-readable trade plan printed to notebook output.
# Copy-paste this into your trading journal.

def print_signal_report(signals: List[dict], today: date):
    """Print formatted trade plan for each signal."""

    if not signals:
        print(f"\n{'═'*58}")
        print(f"  📭  NO TRADE TODAY — {today}")
        print(f"  System ran correctly. No stock passed all 5 stages.")
        print(f"  This is a VALID output. Do not force a trade.")
        print(f"{'═'*58}")
        return

    print(f"\n{'═'*58}")
    print(f"  🔔  {len(signals)} SIGNAL(S) — {today}")
    print(f"{'═'*58}")

    for s in signals:
        icon = "🟢" if s["signal_type"] == "STRONG_BUY" else "🔵"
        print(f"""
{icon} {s['signal_type']} — {s['symbol']}
{'─'*58}
Score: {s['composite_score']}/100  \
(Inst:{s['inst_score']} PA:{s['pa_score']} Vol:{s['vol_score']} Fund:{s['fund_score']})
Days in observation: {s['days_in_obs']}  |  Zone: {s['extension_zone']}

TRADE PLAN:
  CMP           ₹{s['cmp']:>10,.2f}
  Entry range   ₹{s['entry_low']:>10,.2f} – ₹{s['entry_high']:,.2f}
  Stop Loss     ₹{s['sl']:>10,.2f}   ({s['sl_pct']:.1f}% below entry) [{s['sl_type']}]
  ─────────────────────────────────
  T1  (+{(s['t1']/s['entry_mid']-1)*100:.1f}%)  ₹{s['t1']:>10,.2f}   → Sell 50%  | R:R {s['rr_t1']:.1f}:1
  T2  (+{(s['t2']/s['entry_mid']-1)*100:.1f}%)  ₹{s['t2']:>10,.2f}   → Sell rest | R:R {s['rr_t2']:.1f}:1
  T3  (+{(s['t3']/s['entry_mid']-1)*100:.1f}%)  ₹{s['t3']:>10,.2f}   → Trail SL

ALERTS TO SET:
  📳 ₹{s['alert_breakeven']:,.2f} → Move SL to entry (30% of T1)
  🔔 ₹{s['alert_partial']:,.2f}   → SELL 50% NOW (75% of T1 — Sanduma rule)

POSITION:
  Capital   ₹{s['capital_allocated']:>8,.0f}  |  Shares: {s['shares']}
  Max risk  ₹{s['max_risk_inr']:>8,.0f}  ({s['max_risk_pct']:.1f}% of capital)

GTT ORDER:
  Entry trigger: ₹{s['entry_high']:,.2f}  |  Limit: ₹{s['entry_high'] + 5:.2f}
  SL trigger:    ₹{s['sl']:,.2f}  |  Limit: ₹{s['sl'] - 5:.2f}
  ⚠️  Set 9:28 AM alarm. Check Open ≠ High before GTT.

REASONS:
  1. {s['reason_1']}
  2. {s['reason_2']}
  3. {s['reason_3']}

INDICATORS:
  RSI {s.get('rsi_14', 0):.0f}  |  ADX {s.get('adx_14', 0):.0f}  |  \
Delivery {s.get('deliv_up_avg', 0) or 0:.0f}%  |  \
Bull/Bear {s.get('bull_bear_ratio', 0) or 0:.1f}x  |  \
VCP {'✅' if s.get('vcp_detected') else '—'}
{'─'*58}""")


def print_win_rate_summary():
    """Print cumulative win rate from signal performance table."""
    try:
        spark.sql(f"""
            SELECT
                outcome,
                COUNT(*)                          AS count,
                ROUND(AVG(pnl_pct), 2)            AS avg_return_pct,
                ROUND(SUM(pnl_inr), 0)            AS total_pnl_inr,
                ROUND(AVG(days_held), 1)          AS avg_days_held
            FROM {PERFORMANCE_TABLE}
            WHERE outcome != 'OPEN'
            GROUP BY outcome
            ORDER BY outcome
        """).show()

        spark.sql(f"""
            SELECT
                ROUND(
                  SUM(CASE WHEN outcome IN ('HIT_T1','HIT_T2') THEN 1 ELSE 0 END) * 100.0
                  / NULLIF(COUNT(*), 0), 1
                ) AS win_rate_pct,
                COUNT(*) AS total_closed,
                ROUND(SUM(pnl_inr), 0) AS total_pnl_inr
            FROM {PERFORMANCE_TABLE}
            WHERE outcome != 'OPEN'
        """).show()
    except Exception as e:
        print(f"   Performance table empty or error: {e}")


# COMMAND ----------

# DBTITLE 1,CELL 11: DAILY GOLD ORCHESTRATOR
# ── CELL 11: DAILY GOLD ORCHESTRATOR ─────────────────────────────────────────

def run_daily_gold(run_date=None):            # ← CHANGED: optional date parameter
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
    print(f"🥇 GOLD LAYER — {today} ({now_ist.strftime('%H:%M IST')})")
    print(f"{'='*60}")

    if today.weekday() >= 5:
        print("📆 Weekend. Gold skipping.")
        return

    # ── FIX: skip dates with no bhavcopy data (holiday or failed load) ──────
    # Data-driven holiday handling: if Bronze has no EQ rows for this date,
    # don't generate signals against stale data.
    _n = spark.sql(f"""
        SELECT COUNT(*) AS c
        FROM {BHAVCOPY_TABLE}
        WHERE trade_date = '{today}'
        AND   series = 'EQ'
    """).collect()[0]["c"]
    if _n == 0:
        print("📭 No bhavcopy for this date (holiday or load failed). Skipping.")
        return

    batch_id = f"gold_{today.strftime('%Y%m%d')}_{now_ist.strftime('%H%M')}"

    # Step 1: Generate today's signals
    signals = run_signal_generation(today, batch_id)

    # Step 2: Print human-readable trade plan
    print_signal_report(signals, today)

    # Step 3: Update outcomes of all open historical signals
    update_signal_performance(today)

    # Step 4: Win rate summary
    print(f"\n📈 CUMULATIVE PERFORMANCE")
    print_win_rate_summary()

    print(f"\n{'='*60}")
    print(f"✅ GOLD COMPLETE — {today}")
    print(f"{'='*60}")

# COMMAND ----------

# ── CELL 12: MAIN EXECUTION ──────────────────────────────────────────────────

# ── MODE A: FIRST TIME SETUP ──────────────────────────────────────────────────
# setup_gold_schemas()
# run_daily_gold()

# ── MODE B: DAILY SCHEDULED JOB (18:30 IST Mon–Fri) ─────────────────────────
#run_daily_gold()

run_daily_gold(date(2026, 11, 12))

# ── MODE C: INSPECT TODAY'S SIGNALS ──────────────────────────────────────────
# spark.sql(f"""
#     SELECT symbol, signal_type, composite_score,
#            entry_mid, sl, sl_pct, t1, rr_t1,
#            capital_allocated, shares, extension_zone,
#            reason_1, reason_2
#     FROM {SIGNALS_TABLE}
#     WHERE signal_date = CURRENT_DATE()
#     ORDER BY composite_score DESC
# """).show(truncate=False)

# ── MODE D: WIN RATE DASHBOARD ────────────────────────────────────────────────
# print_win_rate_summary()
# spark.sql(f"SELECT * FROM {PERFORMANCE_TABLE} ORDER BY signal_date DESC").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Complete Pipeline — All 5 Notebooks
# MAGIC
# MAGIC | # | Notebook | Schedule | Depends on |
# MAGIC |---|----------|----------|------------|
# MAGIC | 1 | `bronze_nse_bhavcopy_ingest` | 16:45 IST daily | — |
# MAGIC | 2 | `bronze_nse_bulk_block_deals_ingest` | 17:15 IST daily | Notebook 1 |
# MAGIC | 3 | `silver_fundamentals_cache` | 19:30 IST Sunday | — |
# MAGIC | 4 | `silver_stock_indicators` | 18:00 IST daily | 1, 2, 3 |
# MAGIC | 5 | `gold_signal_generator` | 18:30 IST daily | 4 |
# MAGIC
# MAGIC ## What you do each evening after 18:30
# MAGIC ```
# MAGIC Gold notebook prints report in Databricks output:
# MAGIC   → 0 signals → NO TRADE TODAY. Valid. Move on.
# MAGIC   → 1-3 signals → Review trade plan above.
# MAGIC     Set GTT tomorrow at 9:45 AM (not before).
# MAGIC     Set 9:28 AM phone alarm.
# MAGIC     Check: Open ≠ High before GTT fires.
# MAGIC ```

# COMMAND ----------

# %sql
# -- remove duplicate rows (keeps one per symbol + signal date)
# DELETE FROM gold_swing.signal_performance
# WHERE signal_id IN (
#   SELECT signal_id FROM (
#     SELECT signal_id,
#            ROW_NUMBER() OVER (PARTITION BY symbol, signal_date ORDER BY _load_ts DESC) AS rn
#     FROM gold_swing.signal_performance) WHERE rn > 1);

# DELETE FROM gold_swing.signal_history
# WHERE signal_id IN (
#   SELECT signal_id FROM (
#     SELECT signal_id,
#            ROW_NUMBER() OVER (PARTITION BY symbol, signal_date ORDER BY _load_ts DESC) AS rn
#     FROM gold_swing.signal_history) WHERE rn > 1);

# -- reopen the wrongly closed trade so it gets re-evaluated properly
# UPDATE gold_swing.signal_performance
# SET outcome = 'OPEN', outcome_date = NULL, exit_price = NULL,
#     pnl_inr = NULL, pnl_pct = NULL, days_held = NULL
# WHERE symbol = 'SUNDARMFIN';

# COMMAND ----------

# MAGIC %sql
# MAGIC select  * from gold_swing.daily_signals
# MAGIC where signal_date  = '2026-11-06'

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q4: delivery relative to each stock's own 60-day baseline (sets the new tiers)
# MAGIC -- Q5: why is PE null — scrape failure or loss-making?
# MAGIC SELECT COALESCE(f.scrape_status, 'NO_CACHE_ROW') AS scrape_status, COUNT(*) AS stocks,
# MAGIC        concat_ws(', ', slice(collect_list(i.symbol), 1, 12)) AS sample_symbols
# MAGIC FROM silver_swing.stock_indicators i
# MAGIC LEFT JOIN silver_swing.fundamental_cache f ON f.symbol = i.symbol AND f.is_latest = true
# MAGIC WHERE i.trade_date = '2026-11-12' AND i.pe_ratio IS NULL
# MAGIC GROUP BY 1;