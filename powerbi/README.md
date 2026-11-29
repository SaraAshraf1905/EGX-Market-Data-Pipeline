# Power BI dashboard

Airflow writes the metric tables as CSV files into the `exports/` folder (task `export_metrics_csv`).
Power BI reads those files. After each DAG run, press **Refresh** and the dashboard shows the new data.

```
Trigger DAG in Airflow  ->  exports/*.csv rewritten  ->  Refresh in Power BI  ->  updated dashboard
```

## Files read by the dashboard
`metric_symbol_list.csv`, `metric_compare_rebased.csv`, `metric_daily_return.csv`, `metric_drawdown.csv`,
`metric_volatility_30d.csv`, `metric_monthly_return.csv`, `metric_rebased_100.csv`.
Do not rename files or columns, or Refresh will break.

## Set up the report (once)
1. Power BI Desktop → **Home → Transform data → Manage Parameters → New Parameter**:
   name `ExportsFolder`, type Text, current value = the full path of your `exports` folder with a trailing backslash,
   for example `C:\Users\Admin\Desktop\EGX-Market-Data-Pipeline\exports\`.
2. For each file: **New Source → Blank Query → Advanced Editor**, and paste (change the file name per query):
   ```
   let
       Source = Csv.Document(File.Contents(ExportsFolder & "metric_daily_return.csv"),
                [Delimiter=",", Encoding=65001, QuoteStyle=QuoteStyle.Csv]),
       Promoted = Table.PromoteHeaders(Source, [PromoteAllScalars=true])
   in
       Promoted
   ```
   Rename the query to the file name without `.csv`.
3. Set data types: `full_date` = Date; return, price, volatility, drawdown and `rebased_100` columns = Decimal number;
   `year` and `month` = Whole number. Click **Close & Apply**.
4. **Model view:** connect `metric_symbol_list[symbol]` to the `symbol` column of every other table
   (one-to-many, single direction).

## Pages
1. **Overview:** line chart `rebased_100` by `full_date`, legend `symbol` (from `metric_compare_rebased`), slicer on `company_name`.
2. **Risk:** drawdown (`metric_drawdown`) and annualised volatility (`metric_volatility_30d`) for the selected symbol.
3. **Returns:** matrix with `year` as rows, `month` as columns and `monthly_return` as values, formatted as a percentage.

## Refresh
1. Trigger `daily_egx_ingest_and_metrics` in Airflow and wait until all 8 tasks are green.
2. In Power BI Desktop click **Home → Refresh**.

On another machine, change the `ExportsFolder` parameter (**Transform data → Edit parameters**) to that machine's path.
Scheduled refresh in the Power BI Service would need a gateway and a Pro licence and is not used in this project.

Optional: save the report as `powerbi/EGX_Dashboard.pbix` and add screenshots to `docs/images/`.
