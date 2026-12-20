FROM apache/airflow:2.11.0-python3.11
USER root
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*
USER airflow
WORKDIR /opt/reconcile
COPY --chown=airflow:root requirements.txt .
RUN python -m venv /home/airflow/reconcile-venv \
    && /home/airflow/reconcile-venv/bin/pip install --no-cache-dir -r requirements.txt
COPY --chown=airflow:root . .
ENV PYTHONPATH=/opt/reconcile