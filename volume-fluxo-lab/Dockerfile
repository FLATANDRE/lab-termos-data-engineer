FROM eclipse-temurin:25.0.5.1_2-jre AS jre
FROM apache/airflow:3.4.0-python3.12
USER root
COPY --from=jre /opt/java/openjdk /opt/java/openjdk
RUN mkdir -p /opt/airflow/state/spark-events && chown -R airflow:root /opt/airflow/state
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH=/opt/java/openjdk/bin:${PATH}
USER airflow
COPY requirements.txt /tmp/lab-requirements.txt
RUN pip install --no-cache-dir 'apache-airflow==3.4.0' -r /tmp/lab-requirements.txt
