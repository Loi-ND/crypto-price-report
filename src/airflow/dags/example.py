from airflow import DAG
from datetime import datetime
from airflow.providers.standard.operators.python import PythonOperator
import telebot
import os


API_TOKEN = os.getenv("API_TOKEN")
CHANNEL_ID = os.getenv("CHANNEL_ID")
AIRFLOW_HOME = os.getenv("AIRFLOW_HOME")

bot = telebot.TeleBot(API_TOKEN)

def send_file():
    with open(f"{AIRFLOW_HOME}/dags/kpi.xlsx", "rb") as f:
        bot.send_document(
            CHANNEL_ID,
            f,
            caption="""Báo cáo ngày hôm nay là 
Telegram bot completed"""
        )


with DAG(
    dag_id="test_telgram_bot",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    schedule=None
):
    task = PythonOperator(
        task_id="python_operator",
        python_callable=send_file
    )
    task