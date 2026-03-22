from airflow import DAG
from datetime import datetime
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLInsertRowsOperator, SQLExecuteQueryOperator
import requests
import os
from typing import Dict
from datetime import datetime
import pytz

API_ENDPOINT = os.getenv("API_ENDPOINT")

def pull() -> Dict:
    try:
        req = requests.get(API_ENDPOINT)
        data: Dict = req.json()
        bitcoin: Dict = data.get("bitcoin")
        ethereum: Dict = data.get("ethereum")

        tz = pytz.timezone("Asia/Ho_Chi_Minh")
        time_update = datetime.now(tz)

        bitcoin = ("bitcoin", 
                   bitcoin.get("usd"), 
                   bitcoin.get('usd_24h_change'), 
                   bitcoin.get('last_updated_at'),
                   time_update)
        ethereum = ("ethereum", 
                    ethereum.get("usd"),
                    ethereum.get('usd_24h_change'),
                    ethereum.get('last_updated_at'),
                    time_update)
        rows = [bitcoin, ethereum]

        return rows
    except:
        print("Fetch data action failed!")
        return None
    
with DAG(
    dag_id="pull_cryptocurrency_data_every_hour",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False
) as dag:
    task1 = PythonOperator(
        task_id="get_data_from_source",
        python_callable=pull
    )
    
    task2 = SQLInsertRowsOperator(
        task_id="insert_new_raw_data_into_stg_table",
        conn_id="postgres",
        table_name='raw.raw_data_stg',
        preoperator=[
            """
            CREATE TABLE IF NOT EXISTS raw.raw_data_stg (
                crypto_type VARCHAR(20),
                usd REAL,
                usd_24h_change REAL,
                last_updated_at INTEGER,
                time_update TIMESTAMPTZ
            );
            """,
            "TRUNCATE TABLE raw.raw_data_stg;"
        ],
        columns=['crypto_type',
                 'usd',
                 'usd_24h_change',
                 'last_updated_at',
                 'time_update'],
        rows=task1.output
    )

    task3 = SQLExecuteQueryOperator(
        task_id = "merge_data_into_raw_data_table",
        conn_id="postgres",
        sql="""
            MERGE INTO raw.raw_data rd USING raw.raw_data_stg rds
            ON date_trunc('hour', rd.time_update) = date_trunc('hour', rds.time_update) and rd.crypto_type = rds.crypto_type
            WHEN NOT MATCHED THEN
                INSERT (crypto_type, usd, usd_24h_change, last_updated_at, time_update)
                VALUES (rds.crypto_type, rds.usd, rds.usd_24h_change, rds.last_updated_at, rds.time_update);
            """
    )

    task1 >> task2 >> task3