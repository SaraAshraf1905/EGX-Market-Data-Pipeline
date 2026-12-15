# Microsoft Fabric Operational Runbook (`EGX Market Data Platform`)

## 1. Prerequisites in Fabric Workspace
- **Environment (`ENV_EGX_Producer`):** Must include `yfinance==1.8.0`, `confluent-kafka==2.16.2`, and `tzdata==2026.6`.
- **Azure Key Vault (`egx-kv-malak`):** Secret `EVENTSTREAM-CONN` stores the Eventstream Kafka SASL connection string.
- **Eventstream (`ES_EGX_Live_Data`):** Ensure both `EGX_Kafka_Producer` source and `Lakehouse` destination are **Activated** (not paused) before running `PL_EGX`.

## 2. Daily Schedule
- **Recommended schedule:** Daily at **3:30 PM (`Africa/Cairo`, UTC+2)** after EGX closes (`2:30 PM`).
- `NB_EGX_Live_Producer` uses `MARKET_OPEN = 10:00`, `MARKET_CLOSE = 17:00`, `TRADING_WEEKDAYS = {6, 0, 1, 2, 3}` (Sun–Thu), and `IGNORE_MARKET_HOURS = False`.
- For manual off-hours/weekend demos, temporarily set `IGNORE_MARKET_HOURS = True`.

## 3. Capacity & Concurrency Tips (Trial / F2)
- Stop idle Notebook Spark sessions from **Monitor** (or the notebook toolbar) before running `PL_EGX` to avoid `HTTP 430: TooManyRequestsForCapacity`.
- Use the **SQL analytics endpoint** of `EGX_Lakehouse` for ad-hoc table previews instead of opening Lakehouse table previews (which spin up Spark sessions).
- If running on an Azure `F2` capacity (`malakdepicap`), ensure it is **Resumed** before scheduled or manual runs and **Paused** afterward to conserve student credits.
