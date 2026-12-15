-- 1) التأكد من عدم وجود تكرار في الـ fac
IF EXISTS (
    SELECT 1
    FROM fact.fact_daily_price
    GROUP BY symbol_key, date_key, source_key
    HAVING COUNT(*) > 1
)
    THROW 50001, 'DQ FAIL: Duplicate (symbol_key, date_key, source_key) in fact_daily_price', 1;
-- 2) التأكد من إن الـ drawdown مش موجب
IF EXISTS (
    SELECT 1
    FROM analytics.metric_drawdown
    WHERE drawdown > 0.0001
)
    THROW 50002, 'DQ FAIL: Positive drawdown found in metric_drawdown', 1;