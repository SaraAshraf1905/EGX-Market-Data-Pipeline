# Power BI dashboard

Five pages: **Market overview, Stock explorer, Compare stocks, Risk and return, Data and definitions**.
Design previews are in [`previews/`](previews/) (drawn images, not Power BI screenshots).
All formulas are in [`measures.dax`](measures.dax).

## How the data gets to the dashboard
```
Trigger DAG in Airflow
  -> task export_metrics_csv      writes exports/metric_*.csv
  -> task prepare_dashboard_data  writes exports/dashboard/*.csv   (the 6 files Power BI reads)
  -> you press Refresh in Power BI  -> updated dashboard
```
Files in `exports/dashboard/`: `fact_prices.csv`, `fact_monthly.csv`, `dim_symbols.csv`, `dim_date.csv`,
`coverage_summary.csv`, `excluded_symbols.csv`. Do not rename them: Refresh looks for the same file names.

## Before you start
1. Install **Power BI Desktop** (free, Windows): search "Power BI Desktop" in the Microsoft Store.
   No account is needed to build or refresh a report.
2. Run the Airflow DAG once so `exports/dashboard/` exists and contains the 6 files.

## Part A: Load the six files
1. Open Power BI Desktop and close the start pop-up.
2. **Home → Get data → Text/CSV**. Browse to `...\EGX-Market-Data-Pipeline\exports\dashboard\`, choose `fact_prices.csv`, click **Open**.
3. A preview appears. Check the first row is the column names, then click **Load**.
4. Repeat steps 2-3 for the other five files.
5. Click the **Data** icon (table icon, left side). For each table click it and check:
   - `fact_prices[date]`, `fact_monthly[month_start]`, `dim_symbols[first_date]`, `dim_date[Date]` show a **calendar icon** (type Date).
     If not: click the column, then **Column tools → Data type → Date**.
   - Number columns (`close`, `daily_return`, `drawdown`...) show a Σ icon (type Decimal number).

## Part B: Connect the tables (the model)
1. Click the **Model** icon (left side, three connected boxes).
2. Drag **`dim_symbols[symbol]`** onto **`fact_prices[symbol]`**. In the window set Cardinality **One to many (1:*)**, Cross filter direction **Single**. OK.
3. Drag `dim_symbols[symbol]` onto `fact_monthly[symbol]` (same settings).
4. Drag **`dim_date[Date]`** onto **`fact_prices[date]`** (One to many, Single).
5. Drag `dim_date[Date]` onto `fact_monthly[month_start]` (One to many, Single).
6. Leave `coverage_summary` and `excluded_symbols` unconnected.
7. Mark the date table: in the **Data** view click `dim_date`, then **Table tools → Mark as date table → Date column = Date**.

## Part C: Create the measures
1. **Home → Enter data**, name the table `Measures`, click **Load** (an empty table).
2. In the **Data** pane right-click `Measures` → **New measure**.
3. Open `measures.dax`, copy **one** measure (starting at its name, for example `Symbols in Model = ...`) into the formula bar, press Enter.
4. Repeat for all measures in the file. Format them: click a measure → **Measure tools → Format**: `Return...`, `Total Return`, `CAGR`, `Max Drawdown`, `Avg Volatility`, `Best Month`, `Worst Month`, `Monthly Return`, `Drawdown on Market Date`, `Vol on Market Date` as **Percentage**; `Rebased 100` and `Last Close` as decimal with 2 places.

<<<<<<< HEAD
## Part D: Build the pages
General pattern: click an empty area of the page, click a visual type in the **Visualizations** pane, then drag fields from the **Data** pane into the boxes (Axis, Values, ...). Use **Format your visual** (paint-roller icon) for titles and colours.

### Page 1: Market overview
- **Date slicer:** visual *Slicer*, field `dim_date[Date]`, style *Between* (Format → Slicer settings → Options → Style).
- **Four cards:** *Card* visuals with `Symbols in Model`, `Market Date`, `Avg Return Equities`, `Advancers`, and one more with `Decliners`.
- **Bar chart "1-day return by stock":** *Clustered column chart*. X-axis `dim_symbols[symbol]`, Y-axis `Return on Market Date`. In the **Filters** pane add `dim_symbols[asset_class]` = Equities. Sort descending (… → Sort axis → Return on Market Date).
- **Line chart "EGX30 index close":** *Line chart*. X-axis `dim_date[Date]` (use the date, not the hierarchy), Y-axis `Close Price`. Filters pane: `dim_symbols[symbol]` = EGX30.
- **Table "Performance snapshot":** *Table* with `dim_symbols[symbol]`, `dim_symbols[company_name]`, `Last Close`, `Return on Market Date`, `Drawdown on Market Date`, `Vol on Market Date`.

### Page 2: Stock explorer (**Home → New page**)
- **Slicer 1:** `dim_symbols[symbol]`, style *Dropdown*, and in Format → Selection turn **Single select** on.
- **Slicer 2:** `dim_date[Date]`, style *Between*.
- **Five cards:** `Total Return`, `Max Drawdown`, `Avg Volatility`, `Best Month`, `Worst Month`.
- **Close price:** *Line chart*, X-axis `dim_date[Date]`, Y-axis `Close Price`.
- **Drawdown:** *Area chart*, X-axis `dim_date[Date]`, Y-axis `fact_prices[drawdown]` (Average).
- **Volatility:** *Line chart*, X-axis `dim_date[Date]`, Y-axis `fact_prices[volatility_30d]` (Average).
- **Heatmap:** *Matrix*. Rows `fact_monthly[year]`, Columns `fact_monthly[month]`, Values `Monthly Return`.
  Colour: Format → **Cell elements → Background color → On → fx** → Format style *Gradient*, Based on `Monthly Return`,
  minimum red, centre `0` yellow, maximum green.

### Page 3: Compare stocks
- **Slicer:** `dim_symbols[symbol]`, style *List* (multi-select), plus a `dim_date[Date]` *Between* slicer.
- **Line chart "Rebased to 100":** X-axis `dim_date[Date]`, Y-axis `Rebased 100`, Legend `dim_symbols[symbol]`.
  Format → Y-axis → Scale type **Log**.
- **Column chart "Period return":** X-axis `dim_symbols[symbol]`, Y-axis `Total Return`.
- **Table "Comparison":** `dim_symbols[symbol]`, `Total Return`, `CAGR`, `Avg Volatility`, `Max Drawdown`.

### Page 4: Risk and return
- **Slicer:** `dim_date[Date]` *Between*.
- **Scatter chart:** X-axis `Avg Volatility`, Y-axis `CAGR`, **Values** `dim_symbols[symbol]`. Turn on data labels.
- **Column chart "Worst drawdown":** X-axis `dim_symbols[symbol]`, Y-axis `Max Drawdown`, sort ascending.
- **Table "Top 12 by CAGR":** `dim_symbols[symbol]`, `dim_symbols[company_name]`, `CAGR`, `Avg Volatility`, `Max Drawdown`.
  Filters pane → on `dim_symbols[symbol]` choose **Filter type: Top N**, Top 12, By value `CAGR`, then **Apply filter**.

### Page 5: Data and definitions
- **Three cards:** `Symbols in Model`, `Symbols Left Out`, `Price Rows in Model`.
- **Table "Coverage":** all columns of `coverage_summary`.
- **Column chart "Average trading days per symbol per year":** X-axis `dim_date[Year]`, Y-axis `Avg Trading Days per Symbol`.
- **Two text boxes (Insert → Text box):** *Definitions* and *Known data issues*; copy the wording from
  [`previews/page5_data_definitions.png`](previews/page5_data_definitions.png).
- Optional: a table of `excluded_symbols`.

### Finishing
- Rename the pages (right-click the tab → Rename).
- Make slicers affect several pages: **View → Sync slicers**.
- **File → Save as** `powerbi/EGX_Dashboard.pbix`.

## Refresh (every time)
1. Airflow: trigger `daily_egx_ingest_and_metrics` and wait for all 9 tasks to be green.
2. Power BI Desktop: **Home → Refresh**. The data and the measures update.
3. If the report is opened on another PC: **Home → Transform data → Data source settings → Change Source** and
   point each file to that PC's `exports\dashboard` folder.

## Good to know
- The EGX30 index comes from historical files only, so its line ends earlier than the stocks. The KPI date on page 1 is the
  last *market day*: days with a long data gap or an unusual market-wide move are flagged in `dim_date` and skipped.
- Only symbols with 250+ price rows are in the model; the rest are listed in `excluded_symbols.csv`.
- Scheduled refresh in the Power BI Service would need a gateway and a Pro licence, and is not used in this project.
=======
On another machine, change the `ExportsFolder` parameter (**Transform data → Edit parameters**) to that machine's path.
Scheduled refresh in the Power BI Service would need a gateway and a Pro licence and is not used in this project.
>>>>>>> 3bed50122132bda5f56f0a09c57ba9698c922af1
