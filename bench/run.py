"""Run the real Airflow DAG, then inject a failed PostgreSQL publication."""
import argparse
import json
import re
import statistics
import subprocess
import time
from datetime import date
from uuid import uuid4

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--project", default="reconcilelab")
parser.add_argument("--day", type=date.fromisoformat, default=date(2025, 1, 15))
parser.add_argument("--orders", type=int, default=20_000)
parser.add_argument("--runs", type=int, default=3)
args = parser.parse_args()
if not 51 <= args.orders <= 50_000 or not 1 <= args.runs <= 10:
    parser.error("Use 51 to 50,000 orders and one to ten runs")

day = args.day.isoformat()
topic = "reconciliation.benchmark." + uuid4().hex
base = ["docker", "compose", "-p", args.project, "exec", "-T", "-e", "RECONCILIATION_TOPIC=" + topic, "runner"]
python = "/home/airflow/reconcile-venv/bin/python"


def execute(*command, code=0):
    result = subprocess.run(base + list(command), capture_output=True, text=True,
                            encoding="utf8", errors="replace", timeout=240)
    if result.returncode != code:
        raise RuntimeError(f"Expected exit {code}, got {result.returncode}\n{result.stdout}\n{result.stderr}")
    return result.stdout


def read():
    return json.loads(execute(python, "-m", "reconcile.inspect", day))


def ingest(phase):
    return execute(python, "-m", "reconcile.fixtures", day, "--orders", str(args.orders), "--phase", phase)


def airflow():
    start = time.perf_counter()
    logs = execute("airflow", "dags", "test", "reconcile_day", day,
                   "--conf", json.dumps({"business_day": day}))
    elapsed = round(time.perf_counter() - start, 3)
    matches = re.findall(r'\{"day": [^\r\n]+\}', logs)
    if not matches or not re.search(r"PASS=11\s+WARN=0\s+ERROR=0", logs):
        raise RuntimeError("Airflow did not report pipeline results and nine passing dbt tests\n" + logs)
    return dict(json.loads(matches[-1]), airflow_seconds=elapsed)


expected = json.loads(ingest("base"))
runs = []
for _ in range(args.runs):
    runs.append(airflow())
    observed = read()
    assert observed["categories"] == expected["expected"], observed
    assert observed["unique_events"] == expected["unique"], observed
    assert runs[-1]["duplicate_events"] == expected["duplicates"], runs[-1]
    if len(runs) == 1:
        baseline = observed
    else:
        assert observed == baseline, "Repeat output changed"

ingest("late")
execute(python, "-m", "reconcile.pipeline", day, "--crash-before-commit", code=86)
assert read() == baseline, "Committed tables changed after the crash"
recovery = airflow()
observed = read()
assert observed["unique_events"] == baseline["unique_events"] + 1
assert recovery["duplicate_events"] == expected["duplicates"] + 1
categories = dict(baseline["categories"])
categories["matched"] += 1
categories["missing_payment"] -= 1
assert observed["categories"] == categories, observed

ingest("conflict")
failed = subprocess.run(base + [python, "-m", "reconcile.pipeline", day], capture_output=True,
                        text=True, encoding="utf8", errors="replace", timeout=240)
assert failed.returncode != 0 and "Conflicting payloads" in failed.stderr, failed.stderr
assert read() == observed

print(json.dumps(dict(
    synthetic_orders=args.orders, dbt_tests_passed=9, baseline=expected, runs=runs,
    median_events_per_second=round(statistics.median(r["events_per_second"] for r in runs), 2),
    median_pipeline_seconds=round(statistics.median(r["elapsed_seconds"] for r in runs), 3),
    median_airflow_seconds=round(statistics.median(r["airflow_seconds"] for r in runs), 3),
    crash_exit_code=86, rollback_verified=True, conflict_rejected=True,
    recovery=recovery, recovered_categories=categories,
), indent=2))