# Airflow 3.4.0 (versão estável mais recente na data de criação) + DuckDB.
# A imagem oficial já inclui o provider amazon; reinstalamos fixando versões e usando as
# constraints oficiais do Airflow para não quebrar dependências.
FROM apache/airflow:3.4.0-python3.12

ARG AIRFLOW_VERSION=3.4.0
ARG PYTHON_VERSION=3.12
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /requirements.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
