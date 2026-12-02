# Swing-Institutional-Alpha: rules for Claude

## Project
- Personal swing-trading research pipeline on Databricks Free Edition (serverless only).
- Rules: "Institutional Pullback Alpha V2 - Rule Sheet". Follow it exactly; never change a rule without asking.
- Catalog `workspace`; schemas `bronze_swing`, `silver_swing`, `gold_swing`.
- Code lives in `scripts/` as Databricks notebook source (.py).
- Databricks CLI profile: DEFAULT. SQL warehouse ID: c9341a5ca78343e5.

## Safety
- Never DROP, TRUNCATE, DELETE or overwrite existing tables. New work writes only to `*_v2` tables.
- Do not change the current daily notebooks unless I ask.
- Upload test notebooks only to /Workspace/Users/chandrakanthab@gmail.com/Swing-Institutional-Alpha/scripts_v2/.
- Ask before running any job or notebook: Free Edition has a daily compute quota.
- Never print, save or commit tokens or passwords.
- Every read is capped at the run date (no look-ahead). Writes use MERGE, never a delete of a whole day.

## Run SQL
databricks api post /api/2.0/sql/statements --json '{"warehouse_id":"c9341a5ca78343e5","statement":"<SQL>","wait_timeout":"30s"}'

## Evening check (when I say "evening check")
1. Status of tonight's job run.
2. Latest trade_date in bhavcopy, deals and market_state_v2.
3. Market state, new signals and open paper trades from the v2 tables.
4. Anything unusual, in 5 lines or fewer.