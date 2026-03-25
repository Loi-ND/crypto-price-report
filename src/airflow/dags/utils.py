from openpyxl.worksheet import worksheet
from openpyxl.styles import Font, Alignment, PatternFill
from openpyxl.formatting.rule import CellIsRule
import telebot
import os

def adjust_columns(ws: worksheet,
                   header_color: str,
                   change_col: str | None = None) -> None:
    for cell in ws[1]:
        cell.font = Font(bold=True, color="FFFFFF")
        cell.alignment = Alignment(horizontal="center", vertical="center")
        cell.fill = PatternFill(
            start_color=header_color,
            end_color=header_color,
            fill_type="solid"
        )

    # Freeze header row
    ws.freeze_panes = "A2"

    if change_col is not None and ws.max_row > 1:

        green_fill = PatternFill(
            start_color="C6EFCE",
            end_color="C6EFCE",
            fill_type="solid"
        )

        red_fill = PatternFill(
            start_color="FFC7CE",
            end_color="FFC7CE",
            fill_type="solid"
        )

        cell_range = f"{change_col}2:{change_col}{ws.max_row}"

        # Positive → Green
        ws.conditional_formatting.add(
            cell_range,
            CellIsRule(
                operator="greaterThan",
                formula=["0"],
                fill=green_fill
            )
        )

        # Negative → Red
        ws.conditional_formatting.add(
            cell_range,
            CellIsRule(
                operator="lessThan",
                formula=["0"],
                fill=red_fill
            )
        )

    for column in ws.columns:
        max_length = 0
        col_letter = column[0].column_letter

        for cell in column:
            if cell.value is not None:
                max_length = max(max_length, len(str(cell.value)))

        ws.column_dimensions[col_letter].width = max_length + 2


def send_telegram_alert(context):
    """
    context: Airflow cung cấp dict chứa thông tin task, dag, exception ...
    """
    # Thông tin từ context
    dag_id = context.get('dag').dag_id
    task_id = context.get('task_instance').task_id
    execution_date = context.get('logical_date')
    log_url = context.get('task_instance').log_url

    # Token và chat_id Telegram
    API_TOKEN = os.getenv("API_TOKEN")
    CHANNEL_ID = os.getenv("CHANNEL_ID")

    bot = telebot.TeleBot(API_TOKEN)

    # Nội dung message
    message = (
        f"⚠️ Task Failed!\n"
        f"DAG: {dag_id}\n"
        f"Task: {task_id}\n"
        f"Execution Date: {execution_date}\n"
        f"Log: {log_url}"
    )

    bot.send_message(chat_id=CHANNEL_ID,
                     text=message)