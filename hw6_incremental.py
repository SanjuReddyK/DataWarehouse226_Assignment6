from datetime import datetime, timedelta
import os
import requests
import pandas as pd

from airflow import DAG
from airflow.decorators import task
from airflow.operators.python import get_current_context
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook


def get_logical_date():
    context = get_current_context()
    return str(context["logical_date"])[:10]


def get_next_day(date_str):
    date_obj = datetime.strptime(date_str, "%Y-%m-%d")
    next_day = date_obj + timedelta(days=1)
    return next_day.strftime("%Y-%m-%d")


def return_snowflake_conn(con_id):
    hook = SnowflakeHook(snowflake_conn_id=con_id)
    conn = hook.get_conn()
    return conn.cursor()


def get_past_weather(start_date, end_date, latitude, longitude):
    url = "https://archive-api.open-meteo.com/v1/archive"

    params = {
        "latitude": latitude,
        "longitude": longitude,
        "start_date": start_date,
        "end_date": start_date,
        "daily": [
            "temperature_2m_max",
            "temperature_2m_min",
            "precipitation_sum",
            "weather_code"
        ],
        "timezone": "America/Los_Angeles"
    }

    response = requests.get(url, params=params)
    response.raise_for_status()
    data = response.json()

    df = pd.DataFrame({
        "date": data["daily"]["time"],
        "temp_max": data["daily"]["temperature_2m_max"],
        "temp_min": data["daily"]["temperature_2m_min"],
        "precipitation": data["daily"]["precipitation_sum"],
        "weather_code": data["daily"]["weather_code"]
    })

    df["date"] = pd.to_datetime(df["date"]).dt.date
    return df


def save_weather_data(city, latitude, longitude, start_date, end_date, file_path):
    data = get_past_weather(start_date, end_date, latitude, longitude)
    data["city"] = city
    data.to_csv(file_path, index=False)


def populate_table_via_stage(cur, database, schema, table, file_path):
    stage_name = f"TEMP_STAGE_{table}"
    file_name = os.path.basename(file_path)

    cur.execute(f"USE DATABASE {database}")
    cur.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    cur.execute(f"USE SCHEMA {schema}")
    cur.execute(f"CREATE OR REPLACE TEMPORARY STAGE {stage_name}")

    # Quote the file path so Snowflake handles special characters safely
    cur.execute(f"PUT 'file://{file_path}' @{stage_name} AUTO_COMPRESS=FALSE OVERWRITE=TRUE")

    copy_query = f"""
        COPY INTO {database}.{schema}.{table}
        FROM @{stage_name}/{file_name}
        FILE_FORMAT = (
            TYPE = 'CSV'
            FIELD_OPTIONALLY_ENCLOSED_BY = '"'
            SKIP_HEADER = 1
        )
        ON_ERROR = 'CONTINUE'
    """
    cur.execute(copy_query)


@task
def extract(city, longitude, latitude):
    date_to_fetch = get_logical_date()
    next_day_of_date_to_fetch = get_next_day(date_to_fetch)

    # remove spaces from the filename
    safe_city = city.replace(" ", "_")
    file_path = f"/tmp/{safe_city}_{date_to_fetch}.csv"

    save_weather_data(city, latitude, longitude, date_to_fetch, next_day_of_date_to_fetch, file_path)

    print(f"Weather data saved to {file_path}")
    return file_path


@task
def load(file_path, database, schema, target_table):
    date_to_fetch = get_logical_date()
    next_day_of_date_to_fetch = get_next_day(date_to_fetch)

    print(f"========= Incremental update for {date_to_fetch} ==========")
    cur = return_snowflake_conn("Snowflake")

    try:
        cur.execute("BEGIN")

        cur.execute(f"""
            CREATE TABLE IF NOT EXISTS {database}.{schema}.{target_table} (
                date DATE,
                temp_max FLOAT,
                temp_min FLOAT,
                precipitation FLOAT,
                weather_code VARCHAR,
                city VARCHAR
            )
        """)

        # incremental logic: delete the current day's rows, then reload that day
        cur.execute(f"""
            DELETE FROM {database}.{schema}.{target_table}
            WHERE date >= '{date_to_fetch}'
              AND date < '{next_day_of_date_to_fetch}'
        """)

        populate_table_via_stage(cur, database, schema, target_table, file_path)

        cur.execute("COMMIT")
        print(f"Incremental load completed for {date_to_fetch}")

    except Exception as e:
        cur.execute("ROLLBACK")
        print(f"Load failed: {e}")
        raise


with DAG(
    dag_id="weather_ETL_incremental",
    start_date=datetime(2026, 2, 28),
    catchup=False,
    schedule="30 3 * * *",
    tags=["ETL"],
    max_active_runs=1
) as dag:

    CITY = "San Jose"
    LATITUDE = 37.3382
    LONGITUDE = -121.8863

    database = "USER_DB_CATFISH"
    schema = "raw"
    target_table = "weather_incremental"

    file_path = extract(CITY, LONGITUDE, LATITUDE)
    load(file_path, database, schema, target_table)