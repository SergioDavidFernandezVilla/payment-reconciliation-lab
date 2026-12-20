# Payment Reconciliation Lab

Local batch reconciliation for synthetic orders and payment events. It identifies
missing orders, missing payments, currency mismatches and amount mismatches without
sharing real financial data.

```text
Kafka partitions and offset windows
  -> bounded NDJSON extract
  -> PySpark validation and event-ID deduplication
  -> PostgreSQL staging and per-day transaction
  -> dbt reconciled_orders and daily_summary
```

Apache Airflow runs the daily pipeline and the dbt build. PostgreSQL stores the
event date, IDs and amounts in integer minor units. Each Kafka extraction records
partition offsets, input counts and deduplicated counts. Docker Compose provides
the single-machine environment.

## Run the integration benchmark

Install Docker Compose v2 and Python 3.11 or later on your host. From this
repository:

```sh
docker compose -p reconcilelab up -d --build --wait --wait-timeout 120
python bench/run.py --orders 20000 --runs 3
docker compose -p reconcilelab down
```

This starts PostgreSQL, Kafka and the Airflow runner on a private Docker network.
The containers do not publish host ports. The benchmark creates an isolated
Kafka topic and publishes synthetic events. It runs the real Airflow DAG with
`airflow dags test`, which executes both tasks synchronously. This exercises the
DAG and dbt models without running a persistent scheduler or webserver. Shut down
the project after the benchmark. Volumes and previously generated fixture data
are retained.

To use the default topic and backfill a single day:

```sh
docker compose -p reconcilelab exec -T runner /home/airflow/reconcile-venv/bin/python -m reconcile.fixtures 2025-01-15
docker compose -p reconcilelab exec -T runner airflow dags test reconcile_day 2025-01-15
docker compose -p reconcilelab exec -T runner psql -c 'select * from analytics.daily_summary;'
```

Repeated fixture publishes generate further duplicates. Use the benchmark for
repeatable counts because each run creates its own topic. Within the same day
the experiment replaces staging and rebuilds the corresponding marts. Set
`RECONCILIATION_TOPIC` on both ingestion and execution to use a different topic.

## Correctness and failure recovery

- Identical deliveries collapse to one event. Conflicting records under the same
  event ID or competing order records for one order abort the batch.
- The loader captures the end offset of each Kafka partition before polling.
  Readers of the same topic cannot replace a published date using older offsets.
  A replay requires the complete topic from offset zero. The lab aborts on
  missing history, and limits a snapshot to 250,000 Kafka records.
- The PostgreSQL transaction replaces a single business day and records its
  offset window. A process termination after the day-scoped delete rolls back
  the delete. The next Airflow run rebuilds from Kafka and includes late payments.
- dbt aggregates orders and payments, tests uniqueness and accepted statuses,
  and checks the staged and summary counts. Staging and the dbt marts are
  published in separate steps. If dbt fails, retry the DAG before using the new
  report. Cross-currency payments remain exceptions and are never converted.
- GitHub Actions reproduces the duplicate, replay, conflicting-payload and
  crash tests on smaller synthetic batches.

## Recorded local benchmark

Three local runs used the same 20,000 synthetic orders and 43,120 Kafka
deliveries per run.

| Measurement | Result |
| --- | --- |
| Kafka extraction through verified staging commit | 5,456.57 deliveries/s median, 7.902 s median |
| Full DAG with dbt | 13.996 s median |
| Deduplication | 3,920 duplicates removed per run, 39,200 unique events |
| Repeatability | Identical staging and mart content across all three runs |
| Fault and recovery | Terminated the loader after its in-transaction delete; previous staging and marts stayed intact. Airflow rebuilt the report for 20,000 orders in 13.568 s and incorporated one late payment. |
| Data quality | Nine dbt tests passed; conflicting duplicate payloads were rejected. |

The baseline report matched 18,400 orders. It found 400 missing payments,
400 missing orders, 400 amount mismatches and 400 currency mismatches.
After recovery, the late payment moved one order from missing payment to
matched. The measured throughput includes extraction, Spark startup,
validation, deduplication and staging persistence. The full DAG time
also includes dbt models and tests. The recovery time starts when the
replay is invoked after the fault. [Raw results](docs/results.json).

## Scope

This is a bounded, single-broker, batch-processing lab. The run scans a complete
Kafka snapshot for the requested business day. The benchmark uses a single
local Spark driver with two worker threads and reports fixture-specific
throughput. It does not establish distributed scale or scheduled availability.