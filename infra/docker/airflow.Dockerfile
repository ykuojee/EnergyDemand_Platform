FROM apache/airflow:2.10.5-python3.11@sha256:b16e19f925ae0dcabaa2271b37212891ed68bf74e26c2db61f46dddd7d502937

USER root
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && apt-get clean && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /opt/energy/data && python -m venv /opt/energy-venv \
    && chown -R airflow:root /opt/energy /opt/energy-venv

USER airflow
RUN pip install --no-cache-dir 'apache-airflow==2.10.5' 'pyspark==3.5.7' 'minio==7.2.20' 'psycopg[binary]==3.2.9'
COPY --chown=airflow:root requirements/compliance-lock.txt /tmp/compliance-lock.txt
RUN /opt/energy-venv/bin/pip install --no-cache-dir -r /tmp/compliance-lock.txt

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-arm64
ENV ENERGY_DELTA_PYTHON=/opt/energy-venv/bin/python
