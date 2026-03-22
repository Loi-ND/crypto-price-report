from airflow import DAG
from datetime import datetime
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

with DAG(
    dag_id="test_postgres",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    schedule=None
):
    task1 = SQLExecuteQueryOperator(
        task_id="task1",
        conn_id="postgres",
        sql="""
        CREATE TABLE IF NOT EXISTS users (
            id SERIAL PRIMARY KEY,
            name TEXT
        );"""
    )
    task1