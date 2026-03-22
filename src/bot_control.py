from dotenv import load_dotenv
import telebot
import os

load_dotenv()

API_TOKEN = os.getenv("API_TOKEN")
CHANNEL_ID = os.getenv("CHANNEL_ID")

bot = telebot.TeleBot(API_TOKEN)

def send_file():
    with open("./BRANCH Performance KPIs.xlsx", "rb") as f:
        bot.send_document(
            CHANNEL_ID,
            f,
            caption="""Báo cáo ngày hôm nay là 
Telegram bot completed"""
        )

send_file()  
