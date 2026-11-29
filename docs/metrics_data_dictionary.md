# Metrics Data Dictionary (dbt, schema `metrics`)

Built by `dbt-transformations/` on top of `gold.fact_daily_price`. Prices used are `adj_close_price` on traded days only.
| Model | Columns | Meaning |
|---|---|---|
| metric_symbol_list | symbol, company_name, asset_class | One row per symbol that has prices; used for slicers |
| metric_daily_return | symbol, asset_class, full_date, adj_close_price, daily_return | `close_t / close_t-1 - 1`; NULL on the first day |
| metric_rebased_100 | symbol, asset_class, full_date, rebased_100 | Price rebased to 100 at the symbol's first date |
| metric_compare_rebased | symbol, full_date, rebased_100 | Rebased to 100 from one common start date, for fair comparison |
| metric_volatility_30d | symbol, full_date, volatility_annualized | Stdev of daily returns over the last 30 rows x sqrt(252); needs 20+ observations |
| metric_drawdown | symbol, full_date, adj_close_price, running_peak, drawdown | `price / running peak - 1`; 0 = at peak |
| metric_monthly_return | symbol, year, month, month_end_price, monthly_return | Month-end to previous month-end |
| metric_savings_protection | symbol, full_date, rebased_100 | Optional: adds gold in EGP and USD/EGP; only built when `enable_gold_fx` is true |

Tests: no duplicate symbol and day, drawdown never positive, daily return within +/-100%.
