"""
Prepare the dashboard CSVs for Power BI (written by the dashboard teammate, adapted to run inside Airflow).
Usage: python prepare_dashboard_data.py [folder with the metric CSVs] [output_folder]
Defaults: input = EXPORT_DIR or ./exports, output = <input>/dashboard

Input: the metric CSVs written by export_metrics_csv.py. Files WITH a header row (Airflow export) and files
WITHOUT one (manual SSMS export, with BOM and NULL strings) are both accepted; columns are matched by position.
The script
  * names the columns (definitions were verified numerically against the closes)
  * merges the 4 files that share the key (symbol, date) into one fact table
  * keeps only symbols with real history (250+ rows) in the model; the others go to excluded_symbols.csv
  * adds gap_days / valid_return to every price row
  * builds dim_date with a market-day flag (coverage + normal market-wide move)
Outputs: fact_prices, fact_monthly, dim_symbols, dim_date, coverage_summary, excluded_symbols (all .csv)
"""
import sys, pathlib
import numpy as np, pandas as pd

import os
SRC = pathlib.Path(sys.argv[1] if len(sys.argv) > 1 else os.getenv("EXPORT_DIR", "exports"))
OUT = pathlib.Path(sys.argv[2] if len(sys.argv) > 2 else SRC / "dashboard"); OUT.mkdir(parents=True, exist_ok=True)
MIN_HISTORY_ROWS = 250    # about one trading year
MAX_GAP_DAYS = 7          # a return across a longer gap is not a daily return
UNUSUAL_RATIO = 3.0       # market-wide median |return| vs its own 60-day baseline
COVERAGE = 0.6            # share of active symbols that must have a valid return

def rd(names, cols, **k):
    """Read the first existing file of `names`; header row optional; columns assigned by position."""
    names = [names] if isinstance(names, str) else names
    path = next((SRC / n for n in names if (SRC / n).exists()), None)
    if path is None:
        raise FileNotFoundError(f"none of {names} found in {SRC}")
    with open(path, encoding="utf-8-sig") as fh:
        first = fh.readline().split(",")[0].strip().strip('"').lower()
    has_header = first == "symbol"
    return pd.read_csv(path, header=0 if has_header else None, names=cols, encoding="utf-8-sig",
                       na_values=["NULL", ""], **k)


sym = rd("metric_symbol_list.csv", ["symbol", "company_name", "asset_class"])
dr  = rd(["metric_daily_return.csv", "metrics_daily_return.csv"], ["symbol", "asset_class", "date", "close", "daily_return"], parse_dates=["date"])
rb  = rd("metric_rebased_100.csv", ["symbol", "asset_class", "date", "rebased_100"], parse_dates=["date"])
dd  = rd("metric_drawdown.csv", ["symbol", "date", "close", "peak_close", "drawdown"], parse_dates=["date"])
vol = rd("metric_volatility_30d.csv", ["symbol", "date", "volatility_30d"], parse_dates=["date"])
mo  = rd("metric_monthly_return.csv", ["symbol", "year", "month", "month_end_close", "monthly_return"])

# ---------------- all price rows merged, with gap_days
f = dr[["symbol", "date", "close", "daily_return"]]
f = f.merge(rb[["symbol", "date", "rebased_100"]], on=["symbol", "date"], how="left")
f = f.merge(dd[["symbol", "date", "peak_close", "drawdown"]], on=["symbol", "date"], how="left")
f = f.merge(vol, on=["symbol", "date"], how="left")
assert len(f) == len(dr), "merge changed the row count"
f = f.sort_values(["symbol", "date"]).reset_index(drop=True)
f["gap_days"] = f.groupby("symbol").date.diff().dt.days
f["valid_return"] = np.where(f.daily_return.notna() & (f.gap_days <= MAX_GAP_DAYS), "Yes", "No")

# ---------------- symbols: history vs excluded
g = f.groupby("symbol").agg(history_rows=("date", "size"), first_date=("date", "min"), last_date=("date", "max")).reset_index()
s = sym.merge(g, on="symbol", how="left")
s["company_name"] = s.company_name.fillna(s.symbol.map({"EGX30": "EGX30 Index"}))
s["company_name"] = s.company_name.fillna("(no name: ISIN code used as ticker)")
s["history_years"] = ((s.last_date - s.first_date).dt.days / 365.25).round(1)
s["history_class"] = np.select([s.history_rows >= MIN_HISTORY_ROWS, s.history_rows > 2], ["Full history (250+ days)", "Short history (3-249 days)"], "Snapshot only (1-2 days)")
s["isin_as_ticker"] = np.where(s.symbol.str.match(r"^EGS\w{9}$"), "Yes", "No")
keep = s[s.history_rows >= MIN_HISTORY_ROWS].sort_values("symbol").copy()
excl = s[s.history_rows < MIN_HISTORY_ROWS].sort_values(["history_rows", "symbol"], ascending=[False, True]).copy()
excl["reason"] = np.where(excl.history_rows > 2, "Fewer than 250 price rows", "Only one or two price rows (live snapshot), nothing to chart")
cov = s.groupby("history_class").agg(symbols=("symbol", "size"), price_rows=("history_rows", "sum")).reset_index()

fk = f[f.symbol.isin(keep.symbol)].copy()
mk = mo[mo.symbol.isin(keep.symbol)].copy()
mk["month_start"] = pd.to_datetime(dict(year=mk.year, month=mk.month, day=1))
mk = mk[["symbol", "year", "month", "month_start", "month_end_close", "monthly_return"]].sort_values(["symbol", "year", "month"])

# ---------------- dim_date: coverage + unusual-move flag (equities with history only)
eq = fk[fk.symbol.isin(keep[keep.asset_class == "Equities"].symbol)]
valid = eq[eq.valid_return == "Yes"]
byd = valid.groupby("date").agg(valid_return_symbols=("symbol", "nunique"), median_abs_return=("daily_return", lambda x: x.abs().median()))
byd["baseline"] = byd.median_abs_return[byd.valid_return_symbols >= 5].shift(1).rolling(60, min_periods=20).median()
byd["unusual_move_ratio"] = byd.median_abs_return / byd.baseline
gaps = eq.groupby("date").gap_days.median().rename("median_gap_days")
dates = pd.date_range(f"{min(2005, int(f.date.min().year))}-01-01", f"{int(f.date.max().year) + 1}-12-31")
d = pd.DataFrame({"Date": dates}).merge(eq.groupby("date").symbol.nunique().rename("symbols_traded"), left_on="Date", right_index=True, how="left")
d = d.merge(byd[["valid_return_symbols", "median_abs_return", "unusual_move_ratio"]], left_on="Date", right_index=True, how="left")
d = d.merge(gaps, left_on="Date", right_index=True, how="left")
for c in ("symbols_traded", "valid_return_symbols"): d[c] = d[c].fillna(0).astype(int)
act = keep[keep.symbol.isin(eq.symbol.unique())][["first_date", "last_date"]]
d["symbols_active"] = [int(((act.first_date <= x) & (act.last_date >= x)).sum()) for x in d.Date]
d["is_unusual_day"] = np.where(d.unusual_move_ratio > UNUSUAL_RATIO, "Yes", "No")
d["is_market_day"] = np.where((d.valid_return_symbols >= 5) & (d.valid_return_symbols >= COVERAGE * d.symbols_active) & (d.is_unusual_day == "No"), "Yes", "No")
d["date_note"] = np.select([d.median_gap_days > MAX_GAP_DAYS, d.is_unusual_day == "Yes"],
                           ["Long gap since the previous data point (check the data source)", "Unusual market-wide move (median |return| above 3x its baseline)"], "")
d["Year"] = d.Date.dt.year; d["Quarter"] = "Q" + d.Date.dt.quarter.astype(str)
d["MonthNum"] = d.Date.dt.month; d["MonthName"] = d.Date.dt.strftime("%b"); d["YearMonth"] = d.Date.dt.strftime("%Y-%m"); d["DayName"] = d.Date.dt.strftime("%a")
d["median_abs_return"] = d.median_abs_return.round(6); d["unusual_move_ratio"] = d.unusual_move_ratio.round(3)

keep_cols = ["symbol", "company_name", "asset_class", "first_date", "last_date", "history_rows", "history_years"]
for name, df in (("fact_prices", fk), ("fact_monthly", mk), ("dim_symbols", keep[keep_cols]), ("dim_date", d),
                 ("coverage_summary", cov), ("excluded_symbols", excl[["symbol", "company_name", "asset_class", "history_rows", "first_date", "last_date", "isin_as_ticker", "reason"]])):
    df.to_csv(OUT / f"{name}.csv", index=False, date_format="%Y-%m-%d", float_format="%.10g")
    print(f"{name}.csv  rows={len(df):,}")
print("symbols in the model:", len(keep), "| excluded:", len(excl))
_last = d.Date[d.symbols_traded > 0].max()
_recent = d[(d.Date >= _last - pd.Timedelta(days=45)) & (d.date_note != "")]
print("last market day:", d[d.is_market_day == "Yes"].Date.max().date(),
      "| flagged recent dates:", _recent[["Date", "date_note"]].assign(Date=lambda x: x.Date.dt.date).values.tolist())
