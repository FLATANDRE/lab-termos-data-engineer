FROM apache/airflow:3.4.0-python3.12
USER root
RUN mkdir -p /opt/airflow/state && chown airflow:root /opt/airflow/state
USER airflow
COPY requirements.txt /tmp/lab-requirements.txt
RUN pip install --no-cache-dir 'apache-airflow==3.4.0' -r /tmp/lab-requirements.txt
