from airflow import DAG
from datetime import datetime, timedelta
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLInsertRowsOperator, SQLExecuteQueryOperator
import requests
import os
from typing import Dict, List, Tuple
import logging


log = logging.getLogger(__name__)
API_ENDPOINT = os.getenv("API_ENDPOINT")

def pull() -> List[Tuple]:
    try:
        req = requests.get(API_ENDPOINT, timeout=10)
        req.raise_for_status()

        data: Dict = req.json()
        bitcoin: Dict = data.get("bitcoin")
        ethereum: Dict = data.get("ethereum")

        if not bitcoin or not ethereum:
            raise ValueError("Missing crypto data in API response")
        
        time_update = datetime.now()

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
        log.info(f"Fetched {len(rows)} records")
        
        return rows
    except Exception as e:
        raise RuntimeError(f"Fetch data failed: {e}")
    
with DAG(
    dag_id="pull_cryptocurrency_data_every_hour",
    start_date=datetime(2024, 1, 1),
    schedule="@hourly",
    catchup=False
) as dag:
    task1 = PythonOperator(
        task_id="get_data_from_source",
        python_callable=pull,
        retries=3,
        retry_delay=timedelta(minutes=2)
    )
    
    task2 = SQLInsertRowsOperator(
        task_id="insert_new_raw_data_into_stg_table",
        conn_id="postgres",
        table_name='raw.raw_data_stg',
        retries=2,
        retry_delay=timedelta(minutes=1),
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
            """,
        retries=2,
        retry_delay=timedelta(minutes=1),
    )

    task1 >> task2 >> task3