FROM apache/airflow:2.10.5-python3.12
USER root
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless && rm -rf /var/lib/apt/lists/*
RUN mkdir -p /opt/airflow/data && chown airflow:root /opt/airflow/data
USER airflow
RUN pip install --no-cache-dir pyspark==3.5.5 boto3==1.36.26
WORKDIR /opt/bankstream
