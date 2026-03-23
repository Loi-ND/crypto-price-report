FROM python:3.12-slim
RUN pip install 'apache-airflow==3.1.8' \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.1.8/constraints-3.12.txt" &&\
    mkdir -p /workspace/airflow &&\
    pip install pyTelegramBotAPI &&\
    pip install apache-airflow-providers-postgres &&\
    pip install openpyxl pandas
ENV AIRFLOW_HOME=/workspace/airflow
WORKDIR /workspace/airflow