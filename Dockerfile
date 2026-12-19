FROM apache/airflow:2.10.5-python3.11

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

USER airflow
COPY --chown=airflow:root pkgs/pyspark-3.5.3.tar.gz /tmp/pyspark-3.5.3.tar.gz
RUN pip install --default-timeout=300 --retries 10 /tmp/pyspark-3.5.3.tar.gz
RUN pip install --default-timeout=300 --retries 10 numpy