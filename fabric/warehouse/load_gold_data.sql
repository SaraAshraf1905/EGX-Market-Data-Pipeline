CREATE OR ALTER PROCEDURE ops.usp_load_gold_dimensions
    @run_id BIGINT = 1001
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @start_time DATETIME2(0) = SYSUTCDATETIME();
    DECLARE @rows_written BIGINT = 0;

    BEGIN TRY
        -- A. Populate dim.dim_exchange (EGX)
        IF NOT EXISTS (SELECT 1 FROM dim.dim_exchange WHERE exchange_code = 'EGX')
        BEGIN
            INSERT INTO dim.dim_exchange (
                exchange_key, exchange_code, exchange_name, country_code,
                currency_code, timezone, weekend_days, yahoo_suffix
            )
            VALUES (
                1, 'EGX', 'The Egyptian Exchange', 'EG',
                'EGP', 'Africa/Cairo', 'Friday,Saturday', '.CA'
            );
        END

        -- B. Populate dim.dim_source
        MERGE dim.dim_source AS tgt
        USING (
            SELECT 1 AS source_key, 'historical_csv' AS source_code, 'EGX Historical CSV Archive' AS source_name, 'Batch_File' AS source_type, 'EGX_Archive' AS provider, 'Files/bronze_data/' AS landing_path, 'Internal Historical Dataset' AS licence_note, CAST(1 AS BIT) AS is_active
            UNION ALL
            SELECT 2, 'yahoo_finance', 'Yahoo Finance Market API', 'REST_API', 'Yahoo', 'Files/bronze_data/daily/', 'Public Market Data', CAST(1 AS BIT)
            UNION ALL
            SELECT 3, 'tradingview_meta', 'TradingView Symbol Metadata', 'Scraper_API', 'TradingView', 'Files/bronze_data/', 'Metadata Reference', CAST(1 AS BIT)
        ) AS src
        ON tgt.source_code = src.source_code
        WHEN NOT MATCHED THEN
            INSERT (source_key, source_code, source_name, source_type, provider, landing_path, licence_note, is_active)
            VALUES (src.source_key, src.source_code, src.source_name, src.source_type, src.provider, src.landing_path, src.licence_note, src.is_active);

        -- C. Populate dim.dim_currency_pair
        MERGE dim.dim_currency_pair AS tgt
        USING (
            SELECT 1 AS pair_key, 'USD/EGP' AS pair_code, 'USD' AS base_currency, 'EGP' AS quote_currency
            UNION ALL SELECT 2, 'EUR/EGP', 'EUR', 'EGP'
            UNION ALL SELECT 3, 'GBP/EGP', 'GBP', 'EGP'
            UNION ALL SELECT 4, 'SAR/EGP', 'SAR', 'EGP'
            UNION ALL SELECT 5, 'AED/EGP', 'AED', 'EGP'
            UNION ALL SELECT 6, 'KWD/EGP', 'KWD', 'EGP'
        ) AS src
        ON tgt.pair_code = src.pair_code
        WHEN NOT MATCHED THEN
            INSERT (pair_key, pair_code, base_currency, quote_currency)
            VALUES (src.pair_key, src.pair_code, src.base_currency, src.quote_currency);

        -- D. Populate dim.dim_date (1998-01-01 to 2030-12-31) without sys.all_objects
        IF NOT EXISTS (SELECT 1 FROM dim.dim_date)
        BEGIN
            ;WITH D0 AS (SELECT n FROM (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) v(n)),
            Tally AS (
                SELECT (a.n * 10000) + (b.n * 1000) + (c.n * 100) + (d.n * 10) + e.n AS n
                FROM D0 a CROSS JOIN D0 b CROSS JOIN D0 c CROSS JOIN D0 d CROSS JOIN D0 e
            ),
            Dates AS (
                SELECT DATEADD(DAY, n, CAST('1998-01-01' AS DATE)) AS d
                FROM Tally
                WHERE DATEADD(DAY, n, CAST('1998-01-01' AS DATE)) <= '2030-12-31'
            )
            INSERT INTO dim.dim_date (
                date_key, full_date, [year], [quarter], [month], month_name, year_month,
                week_of_year, day_of_month, day_of_week, day_name,
                is_weekend, is_month_end, is_market_holiday, is_egx_trading_day
            )
            SELECT
                CAST(FORMAT(d, 'yyyyMMdd') AS INT) AS date_key,
                d AS full_date,
                CAST(YEAR(d) AS SMALLINT) AS [year],
                CAST(DATEPART(QUARTER, d) AS SMALLINT) AS [quarter],
                CAST(MONTH(d) AS SMALLINT) AS [month],
                DATENAME(MONTH, d) AS month_name,
                FORMAT(d, 'yyyy-MM') AS year_month,
                CAST(DATEPART(WEEK, d) AS SMALLINT) AS week_of_year,
                CAST(DAY(d) AS SMALLINT) AS day_of_month,
                CAST(DATEPART(WEEKDAY, d) AS SMALLINT) AS day_of_week,
                DATENAME(WEEKDAY, d) AS day_name,
                CASE WHEN DATENAME(WEEKDAY, d) IN ('Friday', 'Saturday') THEN 1 ELSE 0 END AS is_weekend,
                CASE WHEN d = EOMONTH(d) THEN 1 ELSE 0 END AS is_month_end,
                CASE WHEN h.date_key IS NOT NULL THEN 1 ELSE 0 END AS is_market_holiday,
                CASE WHEN DATENAME(WEEKDAY, d) NOT IN ('Friday', 'Saturday') AND h.date_key IS NULL THEN 1 ELSE 0 END AS is_egx_trading_day
            FROM Dates
            LEFT JOIN EGX_Lakehouse.dbo.silver_holidays h
                ON CAST(FORMAT(d, 'yyyyMMdd') AS INT) = h.date_key;
        END
        ELSE
        BEGIN
            UPDATE d
            SET d.is_market_holiday = 1,
                d.is_egx_trading_day = 0
            FROM dim.dim_date d
            INNER JOIN EGX_Lakehouse.dbo.silver_holidays h ON d.date_key = h.date_key
            WHERE d.is_market_holiday = 0;
        END

        -- E. MERGE dim.dim_symbol (with auto-generated Surrogate Key: symbol_key)
        DECLARE @max_sym_key INT = ISNULL((SELECT MAX(symbol_key) FROM dim.dim_symbol), 0);

        ;WITH PriceSymbols AS (
            SELECT DISTINCT symbol FROM EGX_Lakehouse.dbo.silver_stock_prices
        ),
        AllSymbols AS (
            SELECT
                s.symbol,
                s.yahoo_ticker,
                LEFT(s.isin, 12) AS isin,
                LEFT(s.company_name, 150) AS company_name,
                'Equity' AS asset_class,
                LEFT(s.instrument_type, 20) AS instrument_type,
                LEFT(s.share_class, 20) AS share_class,
                LEFT(s.currency_code, 3) AS currency_code,
                s.is_primary_listing,
                1 AS exchange_key,
                s.logo_id,
                LEFT(s.metadata_provider, 20) AS metadata_provider,
                CASE WHEN s.isin IS NOT NULL THEN CAST(1 AS BIT) ELSE CAST(0 AS BIT) END AS found_by_isin,
                CAST(1 AS BIT) AS has_metadata,
                CASE WHEN p.symbol IS NOT NULL THEN CAST(1 AS BIT) ELSE CAST(0 AS BIT) END AS has_price_data
            FROM EGX_Lakehouse.dbo.silver_symbols s
            LEFT JOIN PriceSymbols p ON s.symbol = p.symbol
            UNION ALL
            SELECT
                'EGX30', '^CASE30', NULL, 'EGX 30 Price Return Index',
                'Index', 'Benchmark', 'Main', 'EGP',
                CAST(1 AS BIT), 1, NULL, 'EGX_Official',
                CAST(0 AS BIT), CAST(1 AS BIT), CAST(1 AS BIT)
        ),
        NumberedSymbols AS (
            SELECT *,
                @max_sym_key + ROW_NUMBER() OVER (ORDER BY symbol) AS new_symbol_key
            FROM AllSymbols
        )
        MERGE dim.dim_symbol AS tgt
        USING NumberedSymbols AS src
        ON tgt.symbol = src.symbol
        WHEN MATCHED THEN
            UPDATE SET
                tgt.yahoo_ticker = src.yahoo_ticker,
                tgt.isin = src.isin,
                tgt.company_name = src.company_name,
                tgt.asset_class = src.asset_class,
                tgt.instrument_type = src.instrument_type,
                tgt.share_class = src.share_class,
                tgt.currency_code = src.currency_code,
                tgt.is_primary_listing = src.is_primary_listing,
                tgt.logo_id = src.logo_id,
                tgt.metadata_provider = src.metadata_provider,
                tgt.has_price_data = src.has_price_data,
                tgt.updated_at = SYSUTCDATETIME()
        WHEN NOT MATCHED THEN
            INSERT (
                symbol_key, symbol, yahoo_ticker, isin, company_name, asset_class,
                instrument_type, share_class, currency_code, is_primary_listing,
                exchange_key, logo_id, metadata_provider, found_by_isin,
                has_metadata, has_price_data, updated_at
            )
            VALUES (
                src.new_symbol_key, src.symbol, src.yahoo_ticker, src.isin, src.company_name, src.asset_class,
                src.instrument_type, src.share_class, src.currency_code, src.is_primary_listing,
                src.exchange_key, src.logo_id, src.metadata_provider, src.found_by_isin,
                src.has_metadata, src.has_price_data, SYSUTCDATETIME()
            );

        SET @rows_written = @@ROWCOUNT;

        INSERT INTO ops.pipeline_runs (run_id, step_name, status, rows_read, rows_written, message, started_at, finished_at)
        VALUES (@run_id, 'Load_Gold_Dimensions', 'Succeeded', @rows_written, @rows_written, 'Loaded dim_exchange, dim_source, dim_currency_pair, dim_date, dim_symbol', @start_time, SYSUTCDATETIME());
    END TRY
    BEGIN CATCH
        INSERT INTO ops.pipeline_runs (run_id, step_name, status, rows_read, rows_written, message, started_at, finished_at)
        VALUES (@run_id, 'Load_Gold_Dimensions', 'Failed', 0, 0, LEFT(ERROR_MESSAGE(), 500), @start_time, SYSUTCDATETIME());
        THROW;
    END CATCH
END;
GO