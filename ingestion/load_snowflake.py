import os
from datetime import datetime, timezone
from dotenv import load_dotenv
import pandas as pd
import requests
import snowflake.connector

load_dotenv()

OPEN_METEO_URL = (
    "https://api.open-meteo.com/v1/forecast"
    "?latitude=27.7172&longitude=85.3240"
    "&hourly=temperature_2m,precipitation,wind_speed_10m"
    "&past_days=3&forecast_days=1&timezone=UTC"
)


def fetch_weather_df() -> pd.DataFrame:
    resp = requests.get(OPEN_METEO_URL, timeout=30)
    resp.raise_for_status()
    hourly = resp.json()["hourly"]
    df = pd.DataFrame(
        {
            "observed_at": pd.to_datetime(hourly["time"], utc=True).strftime("%Y-%m-%d %H:%M:%S"),
            "temperature_c": hourly["temperature_2m"],
            "precipitation_mm": hourly["precipitation"],
            "wind_speed_kmh": hourly["wind_speed_10m"],
        }
    )
    df = df.dropna(subset=["observed_at", "temperature_c"]).drop_duplicates(subset=["observed_at"])
    df["ingested_at_utc"] = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    return df


def main() -> None:
    df = fetch_weather_df()
    print(f"Fetched {len(df)} rows. Connecting to Snowflake...")

    db_name = os.getenv("SNOWFLAKE_DATABASE", "DE_PROJECT_DB").strip()
    schema_name = os.getenv("SNOWFLAKE_SCHEMA", "SILVER").strip()
    password = (os.getenv("SNOWFLAKE_PASSWORD") or "").strip()

    kwargs = {
        "account": os.environ["SNOWFLAKE_ACCOUNT"].strip(),
        "user": os.environ["SNOWFLAKE_USER"].strip(),
        "role": os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN").strip(),
        "warehouse": os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH").strip(),
        "database": db_name,
        "schema": schema_name,
    }
    if password:
        kwargs["password"] = password
    else:
        kwargs["authenticator"] = os.getenv("SNOWFLAKE_AUTHENTICATOR", "externalbrowser").strip()

    conn = snowflake.connector.connect(**kwargs)
    try:
        with conn.cursor() as cur:
            cur.execute(f"CREATE DATABASE IF NOT EXISTS {db_name}")
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {db_name}.{schema_name}")
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS WEATHER_HOURLY (
                    OBSERVED_AT TIMESTAMP_NTZ PRIMARY KEY,
                    TEMPERATURE_C FLOAT,
                    PRECIPITATION_MM FLOAT,
                    WIND_SPEED_KMH FLOAT,
                    INGESTED_AT_UTC TIMESTAMP_NTZ
                )
                """
            )
            rows = [
                (
                    r.observed_at,
                    float(r.temperature_c),
                    float(r.precipitation_mm),
                    float(r.wind_speed_kmh),
                    r.ingested_at_utc,
                )
                for r in df.itertuples(index=False)
            ]
            cur.executemany(
                """
                MERGE INTO WEATHER_HOURLY AS tgt
                USING (
                    SELECT
                        COLUMN1::TIMESTAMP_NTZ AS OBSERVED_AT,
                        COLUMN2::FLOAT AS TEMPERATURE_C,
                        COLUMN3::FLOAT AS PRECIPITATION_MM,
                        COLUMN4::FLOAT AS WIND_SPEED_KMH,
                        COLUMN5::TIMESTAMP_NTZ AS INGESTED_AT_UTC
                    FROM VALUES (%s, %s, %s, %s, %s)
                ) AS src
                ON tgt.OBSERVED_AT = src.OBSERVED_AT
                WHEN MATCHED THEN UPDATE SET
                    tgt.TEMPERATURE_C = src.TEMPERATURE_C,
                    tgt.PRECIPITATION_MM = src.PRECIPITATION_MM,
                    tgt.WIND_SPEED_KMH = src.WIND_SPEED_KMH,
                    tgt.INGESTED_AT_UTC = src.INGESTED_AT_UTC
                WHEN NOT MATCHED THEN INSERT (
                    OBSERVED_AT, TEMPERATURE_C, PRECIPITATION_MM, WIND_SPEED_KMH, INGESTED_AT_UTC
                ) VALUES (
                    src.OBSERVED_AT, src.TEMPERATURE_C, src.PRECIPITATION_MM, src.WIND_SPEED_KMH, src.INGESTED_AT_UTC
                )
                """,
                rows,
            )
        conn.commit()
        print(f"Success! Merged {len(df)} rows into {db_name}.{schema_name}.WEATHER_HOURLY")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
