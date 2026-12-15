IF EXISTS (SELECT 1 FROM dbo.stg_recent_gold
BEGIN
    -- 1) إضافة الأيام الجديدة لـ dim_date الأول
    WITH src AS (
        SELECT DISTINCT s.date_key,
               TRY_CONVERT(date, CAST(s.date_key AS VARCHAR(8)), 112) AS full_date
        FROM dbo.stg_recent_gold s
    )
    INSERT INTO dim.dim_date
        (date_key, full_date, year, quarter, month, month_name, year_month, week_of_year,
         day_of_month, day_of_week, day_name, is_weekend, is_month_end, is_market_holiday, is_egx_trading_day)
    SELECT
        src.date_key,
        src.full_date,
        YEAR(src.full_date),
        DATEPART(QUARTER, src.full_date),
        MONTH(src.full_date),
        DATENAME(MONTH, src.full_date),
        CAST(YEAR(src.full_date) AS VARCHAR(4)) + '-' + RIGHT('0' + CAST(MONTH(src.full_date) AS VARCHAR(2)), 2),
        DATEPART(ISO_WEEK, src.full_date),
        DAY(src.full_date),
        DATEPART(WEEKDAY, src.full_date),
        DATENAME(WEEKDAY, src.full_date),
        CASE WHEN DATENAME(WEEKDAY, src.full_date) IN ('Friday', 'Saturday') THEN 1 ELSE 0 END,
        CASE WHEN src.full_date = EOMONTH(src.full_date) THEN 1 ELSE 0 END,
        0,
        CASE WHEN DATENAME(WEEKDAY, src.full_date) IN ('Friday', 'Saturday') THEN 0 ELSE 1 END
    FROM src
    WHERE NOT EXISTS (SELECT 1 FROM dim.dim_date d WHERE d.date_key = src.date_key);
    -- 2) MERGE للـ fact من staging
    MERGE fact.fact_daily_price AS t
    USING dbo.stg_recent_gold AS s
    ON  t.symbol_key = s.symbol_key
    AND t.date_key   = s.date_key
    AND t.source_key = s.source_key
    WHEN MATCHED THEN UPDATE SET
        t.open_price        = s.open_price,
        t.high_price        = s.high_price,
        t.low_price         = s.low_price,
        t.close_price       = s.close_price,
        t.adj_close_price   = s.adj_close_price,
        t.volume            = s.volume,
        t.trade_value       = s.trade_value,
        t.dividend_amount   = s.dividend_amount,
        t.stock_split_ratio = s.stock_split_ratio,
        t.capital_gains     = s.capital_gains,
        t.is_traded         = s.is_traded,
        t.dq_flags          = s.dq_flags,
        t.fetched_at_utc    = s.fetched_at_utc,
        t.source_file       = s.source_file,
        t.run_id            = s.run_id,
        t.loaded_at         = s.loaded_at
    WHEN NOT MATCHED THEN INSERT
        (symbol_key, date_key, source_key, open_price, high_price, low_price, close_price,
         adj_close_price, volume, trade_value, dividend_amount, stock_split_ratio, capital_gains,
         is_traded, dq_flags, fetched_at_utc, source_file, run_id, loaded_at)
    VALUES
        (s.symbol_key, s.date_key, s.source_key, s.open_price, s.high_price, s.low_price, s.close_price,
         s.adj_close_price, s.volume, s.trade_value, s.dividend_amount, s.stock_split_ratio, s.capital_gains,
         s.is_traded, s.dq_flags, s.fetched_at_utc, s.source_file, s.run_id, s.loaded_at);
    -- 3) تحديث has_price_data للأسهم الجديدة فقط
    UPDATE d
    SET d.has_price_data = 1,
        d.updated_at = SYSDATETIME()
    FROM dim.dim_symbol d
    WHERE ISNULL(d.has_price_data, 0) = 0
      AND d.symbol_key IN (SELECT DISTINCT symbol_key FROM dbo.stg_recent_gold);
    -- 4) تفريغ الـ staging للتشغيل الجاي
    TRUNCATE TABLE dbo.stg_recent_gold;
END;