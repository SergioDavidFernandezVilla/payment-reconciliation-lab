"""Backfill one business date using Airflow's logical date or an explicit override."""
import subprocess
from datetime import date, timedelta

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator

VENV = "/home/airflow/reconcile-venv/bin"
PROJECT = "/opt/reconcile/dbt"


def load_day(**context):
    override = (context["dag_run"].conf or {}).get("business_day")
    day = date.fromisoformat(override) if override else context["data_interval_start"].date()
    subprocess.run([f"{VENV}/python", "-m", "reconcile.pipeline", day.isoformat()], check=True)


def build_marts():
    subprocess.run([f"{VENV}/dbt", "build", "--project-dir", PROJECT, "--profiles-dir", PROJECT], check=True)


with DAG("reconcile_day", start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
         schedule="@daily", catchup=False, max_active_runs=1,
         default_args={"retries": 1, "retry_delay": timedelta(seconds=20)},
         tags=["reconciliation", "local"]) as dag:
    load = PythonOperator(task_id="load_day", python_callable=load_day)
    marts = PythonOperator(task_id="build_and_test_marts", python_callable=build_marts)
    load >> marts