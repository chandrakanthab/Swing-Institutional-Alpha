# Bronze Layer Pipeline — Swing Institutional Alpha

This document describes the 3 Bronze ingestion notebooks and the GitHub Actions
data download pipeline.

---

## Architecture Overview

```
GitHub Actions (6 PM IST)
    |
    +-- scripts/nse_bulk_deals_downloader.py
    |       Downloads: NSE bulk/block CSVs (live URLs after market close)
    |       Downloads: Nifty 50 OHLCV (Yahoo Finance API — NSE API blocked)
    |       Uploads all CSVs to UC Volume: /Volumes/workspace/bronze_swing/deals_uploads/
    |
    v
UC Volume (staging area)
    |
    +-- bulk_DDMMYYYY.csv      (NSE bulk deals)
    +-- block_DDMMYYYY.csv      (NSE block deals)
    +-- nifty50_DDMMYYYY.csv    (Nifty 50 from Yahoo Finance)
    |
    v
Bronze Notebooks (read from Volume + NSE archives)
    |
    +-- bronze_nse_bhavcopy_ingest      → workspace.bronze_swing.nse_bhavcopy
    +-- bronze_nse_bulk_block_deals_ingest → workspace.bronze_swing.nse_bulk_block_deals
    +-- bronze_nifty_index_ingest       → workspace.bronze_swing.nifty_index
```

**Key design decisions:**
- **NSE API is blocked** from both GitHub Actions and Databricks serverless compute
  (anti-bot protection returns HTML instead of JSON). Solutions:
  - Bulk/block deals: Live CSV URLs on `nsearchives.nseindia.com` (works after
    market close at 4 PM IST). Historical dates require manual browser download.
  - Nifty 50: Yahoo Finance API (`^NSEI`) — reliable, not blocked.
- **Bhavcopy**: Downloaded directly from `nsearchives.nseindia.com` (date-specific
  archive URLs work from Databricks compute). No GitHub Actions needed.
- **UC Volume** is the staging area (DBFS is disabled on this workspace).
- All notebooks are **idempotent** (DELETE partition then INSERT — safe to re-run).

---

## Notebook 1: bronze_nse_bhavcopy_ingest

**Table**: `workspace.bronze_swing.nse_bhavcopy`
**Source**: NSE archives (`nsearchives.nseindia.com/products/content/sec_bhavdata_full_DDMMYYYY.csv`)
**Schedule**: Can run anytime (NSE archive URLs work from Databricks compute)

### Cell Structure
1. **Title** — Markdown overview
2. **Imports + Shared Config** — Loads `shared/config.py` via `exec()`
3. **Schema Setup** — Creates `nse_bhavcopy` + `load_audit` tables (safe to re-run)
4. **NSE Bhavcopy Downloader** — Session management, retry with backoff, primary/fallback URLs
5. **Data Validation & Transformation** — Column mapping, numeric cleaning, derived columns
6. **Delta Writer + Audit** — Idempotent partition DELETE → INSERT
7. **Load Orchestration** — `ingest_one_date()`, `run_daily_load()`, `run_historical_backfill()`
8. **Data Quality Checks** — Validates row counts, nulls, price sanity
9. **Main Execution** — MODE A/B/C/D (uncomment one)

### How to Run
- **MODE A** (first time): `setup_schemas()` + `run_historical_backfill(calendar_days=90)`
- **MODE B** (daily): `run_daily_load()` — smart date detection, loads last trading day
- **MODE C** (recovery): `ingest_one_date(date(2026, 9, 18), session, batch_id, force=True)`
- **MODE D** (inspect): Quality check + market summary (default active)

---

## Notebook 2: bronze_nse_bulk_block_deals_ingest

**Table**: `workspace.bronze_swing.nse_bulk_block_deals`
**Source**: UC Volume CSVs (uploaded by GitHub Actions at 6 PM IST)
**Schedule**: Run after GitHub Actions workflow completes (~6:15 PM IST)

### Cell Structure
1. **Title** — Markdown overview
2. **Imports + Shared Config** — Loads `shared/config.py` via `exec()`
3. **Schema Setup** — Creates `nse_bulk_block_deals` + `bulk_deals_audit` + `client_name_registry`
4. **Client Type Classifier** — Keyword-based: MF/FII_FPI/DII/PROMOTER/HNI/ALGO/OTHER
5. **UC Volume Loader** — Reads `bulk_DDMMYYYY.csv` / `block_DDMMYYYY.csv` from Volume
6. **Data Transformation** — Indian number formatting cleanup, client classification
7. **Delta Writer + Audit** — Idempotent partition DELETE → INSERT
8. **Load Orchestration** — `ingest_deals_for_date()`, `run_daily_deals_load()`, `run_deals_backfill()`
9. **Data Quality Checks** — Validates deals data (less strict — zero-deal days are normal)
10. **Main Execution** — MODE A/B/C/D (uncomment one)

### How to Run
- **MODE A** (first time): `setup_schemas()` + `run_deals_backfill(calendar_days=90)`
- **MODE B** (daily): `run_daily_deals_load()` — reads from UC Volume
- **MODE C** (recovery): `ingest_deals_for_date(date(2026, 9, 18), None, batch_id, force=True)`
- **MODE D** (inspect): Quality check + data summary

### Data Source Details
- **Today's data** (scheduled 6 PM IST): Live CSV from `nsearchives.nseindia.com`
  (published after 4 PM IST market close)
- **Historical dates**: NSE API blocked from GitHub Actions. Download manually from
  `https://www.nseindia.com/reports/bulk-deals` (browser only), then upload CSV
  to UC Volume as `bulk_DDMMYYYY.csv` / `block_DDMMYYYY.csv`

---

## Notebook 3: bronze_nifty_index_ingest

**Table**: `workspace.bronze_swing.nifty_index`
**Source**: UC Volume CSVs (Yahoo Finance `^NSEI` via GitHub Actions)
**Schedule**: Run after GitHub Actions workflow completes (~6:15 PM IST)

### Cell Structure
1. **Title** — Markdown overview (includes Yahoo Finance source description)
2. **Imports + Shared Config** — Loads `shared/config.py` via `exec()`
3. **Schema Setup** — Creates `nifty_index` table
4. **UC Volume Loader + Transform** — Reads `nifty50_DDMMYYYY.csv`, maps columns
5. **Delta Writer + Audit** — Idempotent partition DELETE → INSERT
6. **Load Orchestration** — `ingest_nifty_for_date()`, `run_daily_nifty_load()`
7. **Data Quality Checks** — Validates OHLCV data
8. **Main Execution** — MODE A/B/C/D (uncomment one)

### How to Run
- **MODE A** (first time): `setup_schema()` + `run_daily_nifty_load()`
- **MODE B** (daily): `run_daily_nifty_load()` — reads from UC Volume
- **MODE C** (recovery): `ingest_nifty_for_date(date(2026, 9, 18), batch_id, force=True)`
- **MODE D** (inspect): Quality check + table status

### CSV Format (from Yahoo Finance)
```
TRADE_DATE,OPEN,HIGH,LOW,CLOSE,VOLUME
2026-09-18,23334.70,23389.15,23286.60,23346.40,375300
```

---

## GitHub Actions Workflow

**File**: `.github/workflows/nse_deals_download.yml`
**Script**: `scripts/nse_bulk_deals_downloader.py`
**Schedule**: `30 12 * * 1-5` (12:30 PM UTC = 6:00 PM IST, Mon-Fri)
**Manual trigger**: Available via GitHub Actions UI

### What It Does
1. Downloads NSE bulk deals CSV (live URL — works after market close)
2. Downloads NSE block deals CSV (live URL — works after market close)
3. Downloads Nifty 50 OHLCV from Yahoo Finance API (`^NSEI`)
4. Uploads all 3 CSVs to UC Volume: `/Volumes/workspace/bronze_swing/deals_uploads/`

### Required GitHub Secrets
- `DATABRICKS_HOST` — Workspace URL (e.g., `https://adb-xxx.databricks.com`)
- `DATABRICKS_TOKEN` — Databricks personal access token

### File Naming Convention
| Data | Filename | Source |
|------|----------|--------|
| Bulk deals | `bulk_DDMMYYYY.csv` | NSE archives (live URL) |
| Block deals | `block_DDMMYYYY.csv` | NSE archives (live URL) |
| Nifty 50 | `nifty50_DDMMYYYY.csv` | Yahoo Finance API |

### Limitations
- **Historical bulk/block deals**: NSE API is blocked from GitHub Actions.
  Only today's data (after market close) is available via live CSV URLs.
  For historical dates, download manually from NSE website (browser required).
- **Nifty 50 historical**: Yahoo Finance works for any date (past or present).

---

## Daily Operations Runbook

### Normal Daily Flow (Automatic)
1. **6:00 PM IST** — GitHub Actions workflow runs automatically (cron)
2. Downloads today's bulk/block CSVs + Nifty 50 from Yahoo Finance
3. Uploads to UC Volume
4. **6:15 PM IST** — Run Bronze notebooks (MODE B) to ingest from Volume
   - `bronze_nse_bulk_block_deals_ingest` → MODE B
   - `bronze_nifty_index_ingest` → MODE B
5. Bhavcopy can be run separately (MODE B) — direct NSE archive download

### Manual Trigger
1. Go to: https://github.com/chandrakanthab/Swing-Institutional-Alpha/actions/workflows/nse_deals_download.yml
2. Click **"Run workflow"** → Select `main` → Click **"Run workflow"**
3. Wait for completion (~1-2 min)
4. Run Bronze notebooks MODE B to ingest

### Recovery (Re-load a Specific Date)
1. Ensure the CSV file exists in UC Volume (check with `dbutils.fs.ls`)
2. If missing: download manually from NSE website, upload to Volume
3. Run notebook MODE C with the target date

### First-Time Setup
1. Run each notebook MODE A to create tables + load historical data
2. Order: bhavcopy → bulk/block deals → nifty 50

---

## Shared Config

**File**: `shared/config.py` (notebook ID: 2117488821087994)

All notebooks load this via `exec()` (not `%run` — `%run` doesn't inject variables
on Spark Connect / serverless compute):

```python
import pathlib
_config_path = pathlib.Path("/Workspace/.../shared/config.py")
exec(compile(_config_path.read_text(), str(_config_path), "exec"), globals())
```

Contains: catalog/schema names, table identifiers, NSE URLs/headers, holiday
calendar, strategy parameters, LLM config.

---

## UC Volume

**Path**: `/Volumes/workspace/bronze_swing/deals_uploads/`
**Catalog**: `workspace.bronze_swing`
**Volume**: `deals_uploads`

This is the staging area where GitHub Actions uploads CSVs. Bronze notebooks
read from here. DBFS is disabled on this workspace — UC Volumes are used instead.