# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# ============================================================
# NOTEBOOK : shared_signal_features
# PURPOSE  : ONE place for the extra signal features so the daily
#            Silver run and the backtest use IDENTICAL logic.
#
#   1. Supertrend (14, 3) direction
#   2. ADX direction (rising / falling, not just level)
#   3. Rolling 5-day candle quality (weekly-candle proxy)
#   4. Relative strength vs Nifty (20-day excess return)
#
# PURE pandas/numpy - no Spark. Works in Databricks (%run) and on a
# laptop (from shared_signal_features import compute_extra_features).
#
# HOW TO USE
#   Databricks : %run ./shared_signal_features      (own cell)
#   Local      : from shared_signal_features import *
#
#   extra = compute_extra_features(stock_df, nifty_close_by_date)
#   composite = clip(base_score + extra["extra_points"], 0, 100)
# ============================================================

# COMMAND ----------

import numpy as np
import pandas as pd
from typing import Optional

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