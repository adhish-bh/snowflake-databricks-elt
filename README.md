# Snowflake + Databricks ELT Pipeline

End-to-end data engineering project combining **Databricks** (lakehouse table storage & Delta `MERGE` upserts) and **Snowflake** (cloud data warehouse & daily analytics marts).

## Architecture
1. **Ingest & Clean (`ingestion/ingest_and_sync.py`):** Pulls hourly weather data, deduplicates timestamps, and standardizes types.
2. **Databricks Lakehouse:** Merges cleaned records into `workspace.de_project.silver_weather_hourly`.
3. **Snowflake Warehouse & Marts:** Merges records into `DE_PROJECT_DB.SILVER.WEATHER_HOURLY` and builds `MARTS.FCT_DAILY_WEATHER` (`sql/snowflake_marts.sql`).
