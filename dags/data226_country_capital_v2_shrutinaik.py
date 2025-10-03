from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from datetime import datetime
import requests
import logging
log = logging.getLogger("airflow.task")

SNOWFLAKE_CONN_ID = "snowflake_conn"
TARGET_TABLE = "USER_DB_PYTHON.RAW.COUNTRY_CAPITAL"  

def get_sf_cursor():
    hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
    return hook.get_conn().cursor()

@task
def check_alpha_key(k: str):
    if not k:
        raise ValueError("alpha_vantage_api_key Airflow Variable is missing")
    print(f"Alpha key present (length={len(k)})")

@task
def extract(url: str) -> str:
    r = requests.get(url, timeout=30)
    r.raise_for_status()
    return r.text

@task
def transform(text: str):
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    rows = [ln.split(",", 1) for ln in lines]
    return rows[1:]

@task
def load(records, target_table: str):
    cur = get_sf_cursor()
    try:
        log.info("BEGIN;")
        cur.execute("BEGIN;")

        create_sql = f"CREATE TABLE IF NOT EXISTS {target_table} (country STRING PRIMARY KEY, capital STRING);"
        log.info(create_sql)
        cur.execute(create_sql)

        delete_sql = f"DELETE FROM {target_table};"
        log.info(delete_sql)
        cur.execute(delete_sql)

        insert_sql = f"INSERT INTO {target_table} (country, capital) VALUES (%s, %s);"
        for i, (country, capital) in enumerate(records):
            if i < 10:  # show a few rows like the example
                log.info("%s - %s", country, capital)
            cur.execute(insert_sql, (country, capital))

        log.info("COMMIT;")
        cur.execute("COMMIT;")
        log.info("Loaded %d rows into %s", len(records), target_table)
    except Exception as e:
        log.error("Error during load, ROLLBACK; reason=%s", e)
        cur.execute("ROLLBACK;")
        raise
    finally:
        cur.close()

with DAG(
    dag_id="CountryCapital_v2",
    start_date=datetime(2024, 9, 21),
    schedule="30 2 * * *",
    catchup=False,
    tags=["ETL"],
) as dag:
    alpha_key = Variable.get("alpha_vantage_api_key", default_var=None)
    url = Variable.get("country_capital_url")

    k = check_alpha_key(alpha_key)
    data = extract(url)
    rows = transform(data)
    k >> data >> rows >> load(rows, TARGET_TABLE)
