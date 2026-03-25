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

    hook = PostgresHook(postgres_conn_id="postgres")

    # ===== Lấy tối đa 8 ngày để tính change =====
    sql = """
        SELECT crypto_type, usd, date
        FROM (
            SELECT *,
                ROW_NUMBER() OVER (
                    PARTITION BY crypto_type
                    ORDER BY date DESC
                ) AS rn
            FROM dwh.final_table
        ) t
        WHERE rn <= 8
        ORDER BY crypto_type, date DESC;
    """

    records = hook.get_records(sql=sql)

    # ===== Tách dữ liệu =====
    bitcoin = [r for r in records if r[0] == 'bitcoin']
    ethereum = [r for r in records if r[0] == 'ethereum']

    bitcoin.sort(key=lambda r: r[2], reverse=True)
    ethereum.sort(key=lambda r: r[2], reverse=True)

    # ===== Chỉ lấy 7 ngày hiển thị =====
    btc_7 = bitcoin[:7]
    eth_7 = ethereum[:7]

    # ===== MA7 tính trên dữ liệu hiển thị =====
    btc_ma7 = sum(r[1] for r in btc_7) / len(btc_7)
    eth_ma7 = sum(r[1] for r in eth_7) / len(eth_7)

    # ===== Latest =====
    btc_latest_price = btc_7[0][1]
    eth_latest_price = eth_7[0][1]

    # ===== Yesterday (nếu có) =====
    btc_yesterday_price = bitcoin[1][1] if len(bitcoin) > 1 else btc_latest_price
    eth_yesterday_price = ethereum[1][1] if len(ethereum) > 1 else eth_latest_price

    btc_daily_change = (btc_latest_price - btc_yesterday_price) / btc_yesterday_price
    eth_daily_change = (eth_latest_price - eth_yesterday_price) / eth_yesterday_price

    btc_is_normal = abs(btc_daily_change) <= 0.05
    eth_is_normal = abs(eth_daily_change) <= 0.05

    # ===== Trend 7 days =====
    def get_trend(latest, ma):
        delta = (latest - ma) / ma
        if delta >= 0.01:
            return "Up"
        elif delta <= -0.01:
            return "Down"
        return "Stable"

    btc_7_days_trend = get_trend(btc_latest_price, btc_ma7)
    eth_7_days_trend = get_trend(eth_latest_price, eth_ma7)

    wb = Workbook()

    btc_sheet = wb.active
    btc_sheet.title = "BTC"

    eth_sheet = wb.create_sheet("ETH")
    summary = wb.create_sheet("Summary")

    btc_sheet.append(['Date', 'Price (USD)', 'Daily Change %', '7-Day AVG'])

    for i, row in enumerate(btc_7):

        date_i = row[2]
        price_i = row[1]

        # Có ngày trước trong 7 ngày
        if i < len(btc_7) - 1:
            prev_price = btc_7[i + 1][1]
            daily_change = (price_i - prev_price) / prev_price

        # Nếu có ngày thứ 8 để so sánh
        elif len(bitcoin) > 7:
            prev_price = bitcoin[7][1]
            daily_change = (price_i - prev_price) / prev_price

        else:
            daily_change = None   # Không đủ dữ liệu

        ma7_value = btc_ma7 if i == 0 else None

        btc_sheet.append([date_i, price_i, daily_change, ma7_value])

    eth_sheet.append(['Date', 'Price (USD)', 'Daily Change %', '7-Day AVG'])

    for i, row in enumerate(eth_7):

        date_i = row[2]
        price_i = row[1]

        if i < len(eth_7) - 1:
            prev_price = eth_7[i + 1][1]
            daily_change = (price_i - prev_price) / prev_price

        elif len(ethereum) > 7:
            prev_price = ethereum[7][1]
            daily_change = (price_i - prev_price) / prev_price

        else:
            daily_change = None

        ma7_value = eth_ma7 if i == 0 else None

        eth_sheet.append([date_i, price_i, daily_change, ma7_value])

    today = date.today()

    summary.append(['Date', 'BTC Price', "BTC Change %",
                    "ETH Price", "ETH Change %"])

    max_days = max(len(btc_7), len(eth_7))

    for i in range(max_days):

        # ===== BTC =====
        if i < len(btc_7):
            btc_date = btc_7[i][2]
            btc_price = btc_7[i][1]

            if i < len(btc_7) - 1:
                prev_price = btc_7[i + 1][1]
                btc_change = (btc_price - prev_price) / prev_price
            elif len(bitcoin) > 7:
                prev_price = bitcoin[7][1]
                btc_change = (btc_price - prev_price) / prev_price
            else:
                btc_change = None
        else:
            btc_date = btc_price = btc_change = None

        # ===== ETH =====
        if i < len(eth_7):
            eth_price = eth_7[i][1]

            if i < len(eth_7) - 1:
                prev_price = eth_7[i + 1][1]
                eth_change = (eth_price - prev_price) / prev_price
            elif len(ethereum) > 7:
                prev_price = ethereum[7][1]
                eth_change = (eth_price - prev_price) / prev_price
            else:
                eth_change = None
        else:
            eth_price = eth_change = None

        summary.append([
            btc_date,
            btc_price, btc_change,
            eth_price, eth_change
        ])


    for row in summary.iter_rows(min_row=2):

        # BTC Change %
        if row[2].value is not None:
            row[2].number_format = "0.00%"

        # ETH Change %
        if row[4].value is not None:
            row[4].number_format = "0.00%"
    for sheet in [btc_sheet, eth_sheet]:

        # Format date
        for row in sheet.iter_rows(min_row=2, max_col=1):
            if row[0].value:
                row[0].number_format = "yyyy-mm-dd"

        # Format %
        for row in sheet.iter_rows(min_row=2, min_col=3, max_col=3):
            if row[0].value is not None:
                row[0].number_format = "0.00%"

    AIRFLOW_HOME = os.getenv("AIRFLOW_HOME", "/opt/airflow")

    adjust_columns(btc_sheet, "F7931A", "C")
    adjust_columns(eth_sheet, "627EEA", "C")
    adjust_columns(summary, "2E7D32", "C")
    adjust_columns(summary, "2E7D32", "E")
    file_path = f"{AIRFLOW_HOME}/reports/crypto_report_{today.strftime('%Y%m%d')}.xlsx"

    wb.save(file_path)

    return {
        'BTC': [btc_is_normal, btc_7_days_trend,
                btc_latest_price, btc_daily_change],

        'ETH': [eth_is_normal, eth_7_days_trend,
                eth_latest_price, eth_daily_change],

        'date': today
    }
    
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