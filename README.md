# Crypto Price Report Project

An Apache Airflow pipeline for monitoring Bitcoin and Ethereum prices, storing data in PostgreSQL, and sending daily Excel reports via Telegram.

## Features

- Hourly data collection from CoinGecko API
- PostgreSQL storage with staging and final tables
- Daily Excel reports with trend analysis and anomaly detection
- Telegram notifications and failure alerts
- Dockerized setup with Airflow and Postgres

## Quick Start

1. Clone and navigate to the project directory
2. Create `.env` file like `.env.example` with:
   ```
   API_ENDPOINT=https://api.coingecko.com/api/v3/simple/price?ids=bitcoin,ethereum&vs_currencies=usd&include_24hr_change=true&include_last_updated_at=true
   API_TOKEN=your_telegram_bot_token
   CHANNEL_ID=your_telegram_channel_id
   ```
3. Run `docker-compose up -d`
4. Access Airflow UI at `http://localhost:8080`

## Warnings: Please run all script in `init.sql` to create schemas in postgresql before trigger any dag

## Project Structure

- `docker-compose.yaml`: Services configuration
- `src/airflow/dags/`: DAG definitions and utilities
- `src/postgres/init.sql`: Database schema
- `src/airflow/reports/`: Generated reports

## Usage

- Enable DAGs in Airflow UI
- `pull_cryptocurrency_data_every_hour`: Hourly data ingestion
- `update_final_table_and_send_message`: Daily reports

## Requirements

- Docker & Docker Compose
- Telegram bot token and channel ID
- CoinGecko API access (free)