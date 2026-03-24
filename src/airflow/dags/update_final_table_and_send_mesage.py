from airflow import DAG
from datetime import datetime, timedelta, date
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
import telebot
import os
from typing import Dict, List
import logging
from openpyxl import Workbook
from utils import adjust_columns, send_telegram_alert


AIRFLOW_HOME = os.getenv("AIRFLOW_HOME")
log = logging.getLogger(__name__)

def extract_and_transform() -> Dict[str, List]:

    hook = PostgresHook(postgres_conn_id = "postgres")
    sql =   """
            SELECT crypto_type, usd, date
            FROM (
                SELECT *,
                    ROW_NUMBER() OVER (
                        PARTITION BY crypto_type
                        ORDER BY date DESC
                    ) AS rn
                FROM dwh.final_table
            ) t
            WHERE rn <= 7
            ORDER BY crypto_type, date;
            """
    records = hook.get_records(sql=sql)
    bitcoin = [record for record in records if record[0] == 'bitcoin']
    ethereum = [record for record in records if record[0] == 'ethereum']


    bitcoin = sorted(bitcoin, key=lambda record: record[-1], reverse=True)
    ethereum = sorted(ethereum, key=lambda record: record[-1], reverse=True)

    # Get latest record each coin
    btc_latest = bitcoin[0]
    eth_latest = ethereum[0]

    # Calculate mean average price for latest 7 days for each coin
    btc_ma7 = sum([row[1] for row in bitcoin]) / len(bitcoin)
    eth_ma7 = sum([row[1] for row in ethereum]) / len(ethereum)

    btc_yesterday = bitcoin[0]
    eth_yesterday = ethereum[0]
    if len(bitcoin) > 1:
        btc_yesterday = bitcoin[1]
    if len(ethereum) > 1:
        eth_yesterday = ethereum[1]

    btc_latest_price = btc_latest[1]
    eth_latest_price = eth_latest[1]
    btc_yesterday_price = btc_yesterday[1]
    eth_yesterday_price = eth_yesterday[1]
    
    btc_daily_change = (btc_latest_price - btc_yesterday_price) / btc_yesterday_price
    eth_daily_change = (eth_latest_price - eth_yesterday_price) / eth_yesterday_price

    btc_is_normal = True if abs(btc_daily_change) <= 0.05 else False
    eth_is_normal = True if abs(eth_daily_change) <= 0.05 else False

    btc_7_days_trend = "Stable"
    eth_7_days_trend = "Stable"

    btc_7_days_delta = (btc_latest[1] - btc_ma7) / btc_ma7
    eth_7_days_delta = (eth_latest[1] - eth_ma7) / eth_ma7

    if btc_7_days_delta >= 0.01 :
        btc_7_days_trend = "Up"
    elif btc_7_days_delta <= -0.01:
        btc_7_days_trend = "Down"

    if eth_7_days_delta >= 0.01:
        eth_7_days_trend = "Up"
    elif eth_7_days_delta <= -0.01:
        btc_7_days_trend = "Down"
    
    btc_latest_date = btc_latest[2]
    eth_latest_date = eth_latest[2]

    wb = Workbook()

    wb.create_sheet("ETH")
    wb.create_sheet("Summary")

    btc = wb.active
    btc.title = "BTC"
    eth = wb["ETH"]
    summary = wb["Summary"]

    today = date.today()
    btc.append(['Date', 'Price (USD)', 'Daily Change %', '7-Day AVG'])
    btc.append([btc_latest_date, btc_latest_price, btc_daily_change, btc_ma7])

    eth.append(['Date', 'Price (USD)', 'Daily Change %', '7-Day AVG'])
    eth.append([eth_latest_date, eth_latest_price, eth_daily_change, eth_ma7])

    summary.append(['Date', 'BTC Price', "BTC Change %", "ETH Price", "ETH Change %"])
    summary.append([today, btc_latest_price, btc_daily_change, eth_latest_price, eth_daily_change])

    summary["A2"].number_format = "yyyy-mm-dd"
    btc["A2"].number_format = "yyyy-mm-dd"
    eth["A2"].number_format = "yyyy-mm-dd"
    adjust_columns(btc, "F7931A", "C")      
    adjust_columns(eth, "627EEA", "C")      
    adjust_columns(summary, "2E7D32")       

    wb.save(f"{AIRFLOW_HOME}/reports/crypto_report_{today.strftime('%Y%m%d')}.xlsx")
    
    return {'BTC': [btc_is_normal, btc_7_days_trend, btc_latest_price, btc_daily_change],
            'ETH': [eth_is_normal, eth_7_days_trend, eth_latest_price, eth_daily_change],
            'date': today}
    
def send_message_to_telebot(input: Dict[str, List]) -> None:
    btc = input.get('BTC')
    eth = input.get('ETH')
    date = input.get('date')

    btc_is_normal, btc_7_days_trend, btc_latest_price, btc_daily_change = btc
    eth_is_normal, eth_7_days_trend, eth_latest_price, eth_daily_change = eth

    normaly = btc_is_normal and eth_is_normal

    if btc_7_days_trend == "Up":
        btc_trend_icon = "⬆"
    elif btc_7_days_trend == "Stable":
        btc_trend_icon = "➡"
    else:
        btc_trend_icon = "⬇"
    
    if eth_7_days_trend == "Up":
        eth_trend_icon = "⬆"
    elif eth_7_days_trend == "Stable":
        eth_trend_icon = "➡"
    else:
        eth_trend_icon = "⬇"

    if normaly:
        
        message = f"""📊 Daily Crypto Report — {date}
──────────────────────────────
BTC:  ${btc_latest_price:,.2f}  |  {btc_daily_change:+.2%}  |  7d: {btc_trend_icon} {btc_7_days_trend}
ETH:  ${eth_latest_price:,.2f}  |  {eth_daily_change :+.2%}  |  7d: {eth_trend_icon} {eth_7_days_trend}
──────────────────────────────
⚠ No anomalies detected."""
    else:
        message = f"""📊 Daily Crypto Report — {date}
──────────────────────────────
BTC:  ${btc_latest_price:,.2f}  |  {btc_daily_change:+.2%}  |  7d: {btc_trend_icon} {btc_7_days_trend}
ETH:  ${eth_latest_price:,.2f}  |  {eth_daily_change :+.2%}  |  7d: {eth_trend_icon} {eth_7_days_trend}
──────────────────────────────
🚨 Anomaly Warning"""
    
    API_TOKEN = os.getenv("API_TOKEN")
    CHANNEL_ID = os.getenv("CHANNEL_ID")

    bot = telebot.TeleBot(API_TOKEN)

    with open(f"{AIRFLOW_HOME}/reports/crypto_report_{date.strftime('%Y%m%d')}.xlsx", "rb") as f:
        bot.send_document(
            CHANNEL_ID,
            f,
            caption=message
        )


with DAG(
    dag_id="update_final_table_and_send_mesage",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    on_failure_callback=send_telegram_alert
) as dag:

    task1 = SQLExecuteQueryOperator(
        task_id="update_final_table",
        conn_id="postgres",
        sql="""
            MERGE INTO dwh.final_table ft USING
            (
                SELECT DISTINCT ON (rd.crypto_type)
                rd.crypto_type,
                rd.usd,
                DATE(to_timestamp(rd.last_updated_at)) AS date
                FROM raw.raw_data rd
                ORDER BY rd.crypto_type, rd.last_updated_at DESC
            ) rd
            ON ft.crypto_type = rd.crypto_type AND ft.date = rd.date
            WHEN NOT MATCHED THEN
	            INSERT (crypto_type, usd, date) VALUES (rd.crypto_type, rd.usd, rd.date);
            """,
        retries=3,
        retry_delay=timedelta(minutes=2)
    )

    task2 = PythonOperator(
        task_id = "extract_and_transform",
        python_callable=extract_and_transform,
        retries=3,
        retry_delay=timedelta(minutes=2)
    )

    task3 = PythonOperator(
        task_id = "send_message_to_telebot",
        python_callable=send_message_to_telebot,
        retries = 3,
        retry_delay=timedelta(minutes=2),
        op_kwargs={'input': task2.output}
    )
    task1 >> task2 >> task3