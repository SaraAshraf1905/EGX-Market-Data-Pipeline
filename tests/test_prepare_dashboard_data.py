import subprocess
import sys
from pathlib import Path

import numpy as np
import pandas as pd

SCRIPT = Path(__file__).resolve().parents[1] / "src" / "export" / "prepare_dashboard_data.py"


def _write_inputs(folder: Path) -> None:
    rng = np.random.default_rng(1)
    days = pd.bdate_range("2024-01-01", periods=300)
    rows = {"AAA": days, "BBB": days, "SHORT": days[:3]}   # SHORT has too little history -> excluded
    dr, rb, dd, vol, mo = [], [], [], [], []
    for sym, d in rows.items():
        close = 10 * np.cumprod(1 + rng.normal(0, 0.01, len(d)))
        ret = pd.Series(close).pct_change().to_numpy()
        peak = np.maximum.accumulate(close)
        dr += [(sym, "Equities", x.date(), c, r) for x, c, r in zip(d, close, ret)]
        rb += [(sym, "Equities", x.date(), 100 * c / close[0]) for x, c in zip(d, close)]
        dd += [(sym, x.date(), c, p, c / p - 1) for x, c, p in zip(d, close, peak)]
        vol += [(sym, x.date(), 0.3) for x in d[30:]]
        mo += [(sym, 2024, 1, close[0], np.nan)]
    cols = {
        "metric_daily_return": (dr, ["symbol", "asset_class", "full_date", "adj_close_price", "daily_return"]),
        "metric_rebased_100": (rb, ["symbol", "asset_class", "full_date", "rebased_100"]),
        "metric_drawdown": (dd, ["symbol", "full_date", "adj_close_price", "running_peak", "drawdown"]),
        "metric_volatility_30d": (vol, ["symbol", "full_date", "volatility_annualized"]),
        "metric_monthly_return": (mo, ["symbol", "year", "month", "month_end_price", "monthly_return"]),
    }
    for name, (data, c) in cols.items():
        pd.DataFrame(data, columns=c).to_csv(folder / f"{name}.csv", index=False)
    pd.DataFrame({"symbol": list(rows), "company_name": ["A Co", "B Co", "Short Co"],
                  "asset_class": "Equities"}).to_csv(folder / "metric_symbol_list.csv", index=False)


def test_prepare_builds_the_six_dashboard_files(tmp_path):
    _write_inputs(tmp_path)
    subprocess.run([sys.executable, "-I", str(SCRIPT), str(tmp_path)], check=True, capture_output=True)
    out = tmp_path / "dashboard"
    for name in ("fact_prices", "fact_monthly", "dim_symbols", "dim_date", "coverage_summary", "excluded_symbols"):
        assert (out / f"{name}.csv").exists(), name

    symbols = pd.read_csv(out / "dim_symbols.csv")
    assert sorted(symbols.symbol) == ["AAA", "BBB"]                # 250+ rows kept
    excluded = pd.read_csv(out / "excluded_symbols.csv")
    assert list(excluded.symbol) == ["SHORT"]                      # short history left out

    fact = pd.read_csv(out / "fact_prices.csv")
    assert {"gap_days", "valid_return", "drawdown", "volatility_30d"} <= set(fact.columns)
    assert len(fact) == 600


def test_dim_date_covers_the_data_and_next_year(tmp_path):
    _write_inputs(tmp_path)
    subprocess.run([sys.executable, "-I", str(SCRIPT), str(tmp_path)], check=True, capture_output=True)
    dim = pd.read_csv(tmp_path / "dashboard" / "dim_date.csv", parse_dates=["Date"])
    assert dim.Date.min() <= pd.Timestamp("2024-01-01")
    assert dim.Date.max() == pd.Timestamp("2026-12-31")           # data ends in 2025, so last year + 1
