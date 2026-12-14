import os
from datetime import datetime, timezone
from databricks import sql as databricks_sql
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
    print("[1/3] Fetching hourly weather data from Open-Meteo...")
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
    print(f"      Fetched {len(df)} clean hourly rows.")
    return df


def load_to_databricks(df: pd.DataFrame) -> None:
    print("[2/3] Connecting to Databricks SQL Warehouse...")
    hostname = os.environ["DATABRICKS_SERVER_HOSTNAME"].strip()
    http_path = os.environ["DATABRICKS_HTTP_PATH"].strip()
    token = os.environ["DATABRICKS_TOKEN"].strip()

    with databricks_sql.connect(
        server_hostname=hostname,
        http_path=http_path,
        access_token=token,
    ) as conn:
        with conn.cursor() as cur:
            cur.execute("CREATE SCHEMA IF NOT EXISTS workspace.de_project")
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS workspace.de_project.silver_weather_hourly (
                    observed_at TIMESTAMP,
                    temperature_c DOUBLE,
                    precipitation_mm DOUBLE,
                    wind_speed_kmh DOUBLE,
                    ingested_at_utc TIMESTAMP
                )
                """
            )
            for row in df.itertuples(index=False):
                cur.execute(
                    """
                    MERGE INTO workspace.de_project.silver_weather_hourly AS target
                    USING (
                        SELECT
                            CAST(? AS TIMESTAMP) AS observed_at,
                            CAST(? AS DOUBLE) AS temperature_c,
                            CAST(? AS DOUBLE) AS precipitation_mm,
                            CAST(? AS DOUBLE) AS wind_speed_kmh,
                            CAST(? AS TIMESTAMP) AS ingested_at_utc
                    ) AS src
                    ON target.observed_at = src.observed_at
                    WHEN MATCHED THEN UPDATE SET
                        target.temperature_c = src.temperature_c,
                        target.precipitation_mm = src.precipitation_mm,
                        target.wind_speed_kmh = src.wind_speed_kmh,
                        target.ingested_at_utc = src.ingested_at_utc
                    WHEN NOT MATCHED THEN INSERT (
                        observed_at, temperature_c, precipitation_mm, wind_speed_kmh, ingested_at_utc
                    ) VALUES (
                        src.observed_at, src.temperature_c, src.precipitation_mm, src.wind_speed_kmh, src.ingested_at_utc
                    )
                    """,
                    [
                        row.observed_at,
                        float(row.temperature_c),
                        float(row.precipitation_mm),
                        float(row.wind_speed_kmh),
                        row.ingested_at_utc,
                    ],
                )
    print(f"      Databricks Silver updated with {len(df)} hourly records.")


def load_to_snowflake(df: pd.DataFrame) -> None:
    print("[3/3] Connecting to Snowflake...")
    authenticator = os.getenv("SNOWFLAKE_AUTHENTICATOR", "externalbrowser").strip()
    password = (os.getenv("SNOWFLAKE_PASSWORD") or "").strip()
    db_name = os.getenv("SNOWFLAKE_DATABASE", "DE_PROJECT_DB").strip()
    schema_name = os.getenv("SNOWFLAKE_SCHEMA", "SILVER").strip()

    connect_kwargs = {
        "account": os.environ["SNOWFLAKE_ACCOUNT"].strip(),
        "user": os.environ["SNOWFLAKE_USER"].strip(),
        "role": os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN").strip(),
        "warehouse": os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH").strip(),
        "database": db_name,
        "schema": schema_name,
    }

    if password:
        connect_kwargs["password"] = password
    else:
        connect_kwargs["authenticator"] = authenticator

    conn = snowflake.connector.connect(**connect_kwargs)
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
        print(f"      Snowflake {db_name}.{schema_name}.WEATHER_HOURLY merged with {len(df)} hourly records.")
    finally:
        conn.close()


def main() -> None:
    df = fetch_weather_df()
    load_to_databricks(df)
    load_to_snowflake(df)
    print("Pipeline complete!")


if __name__ == "__main__":
    main()