"""Validate, deduplicate and atomically replace a synthetic business day."""
import argparse
import json
import os
import tempfile
import time
from datetime import date
from pathlib import Path

import psycopg
from psycopg.types.json import Jsonb
from pyspark.sql import SparkSession, functions as F, types as T

from reconcile.kafka_io import TOPIC, extract


COLUMNS = ["business_day", "event_id", "order_id", "kind", "amount_minor", "currency"]
EVENT = T.StructType([
    T.StructField(name, T.LongType() if name == "amount_minor" else T.StringType())
    for name in COLUMNS
])


def transform(spark, event_file, day):
    events = spark.read.schema(EVENT).option("mode", "FAILFAST").json(str(event_file))
    invalid = (
        F.col("business_day").isNull()
        | F.to_date("business_day").isNull()
        | ~F.col("business_day").rlike(r"^\d{4}-\d{2}-\d{2}$")
        | F.col("event_id").isNull()
        | ~F.col("event_id").rlike(r"^[A-Za-z0-9_-]{1,120}$")
        | F.col("order_id").isNull()
        | ~F.col("order_id").rlike(r"^[A-Za-z0-9_-]{1,100}$")
        | F.col("kind").isNull()
        | ~F.col("kind").isin("order", "payment")
        | F.col("amount_minor").isNull()
        | ~F.col("amount_minor").between(1, 10**12)
        | F.col("currency").isNull()
        | ~F.col("currency").rlike(r"^[A-Z]{3}$")
    )
    selected = events.where(F.col("business_day") == day).cache()
    if events.where(invalid).limit(1).count():
        raise ValueError("Kafka contains an invalid event")
    count = selected.count()
    if not count:
        raise ValueError("No Kafka events for the requested business day")
    distinct = selected.dropDuplicates(COLUMNS).cache()
    if distinct.groupBy("event_id").count().where("count > 1").limit(1).count():
        raise ValueError("Conflicting payloads for the same event ID")
    orders = distinct.where("kind = 'order'")
    if orders.groupBy("order_id").count().where("count > 1").limit(1).count():
        raise ValueError("More than one order event for an order ID")
    return distinct, count


def publish(day, rows, ranges, kafka_count, count, crash):
    unique = 0
    with psycopg.connect("") as connection, connection.cursor() as cursor:
        cursor.execute("SELECT pg_advisory_xact_lock(9131, %s)", (date.fromisoformat(day).toordinal(),))
        cursor.execute("SELECT offset_window FROM staging.runs WHERE business_day = %s", (day,))
        stored = cursor.fetchone()
        if stored and stored[0]["topic"] == TOPIC:
            former = stored[0]["partitions"]
            if any(int(key) not in ranges or ranges[int(key)][1] < high
                   for key, (_, high) in former.items()):
                raise RuntimeError("Cannot replace a published day with older Kafka offsets")
        cursor.execute("DELETE FROM staging.events WHERE business_day = %s", (day,))
        if crash:
            # Only the explicit integration-test flag enables this process fault.
            os._exit(86)
        with cursor.copy("""
            COPY staging.events (business_day, event_id, order_id, kind, amount_minor, currency) FROM STDIN
        """) as copy:
            for row in rows:
                copy.write_row(tuple(row[key] for key in COLUMNS))
                unique += 1
        cursor.execute("""
            INSERT INTO staging.runs VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (business_day) DO UPDATE SET
                offset_window = excluded.offset_window, kafka_records = excluded.kafka_records,
                input_events = excluded.input_events, unique_events = excluded.unique_events
        """, (day, Jsonb(dict(topic=TOPIC, partitions=ranges)), kafka_count, count, unique))
    return unique


def run(day, crash=False):
    day = date.fromisoformat(day).isoformat()
    start = time.perf_counter()
    with tempfile.TemporaryDirectory() as directory:
        source = Path(directory) / "events.json"
        ranges, kafka_count = extract(source)
        kafka_seconds = time.perf_counter() - start
        spark = (
            SparkSession.builder.master("local[2]").appName("payment-reconciliation")
            .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "4")
            .config("spark.driver.memory", "1g").getOrCreate()
        )
        spark.sparkContext.setLogLevel("ERROR")
        try:
            distinct, count = transform(spark, source, day)
            unique = publish(day, distinct.toLocalIterator(), ranges, kafka_count, count, crash)
        finally:
            spark.stop()
    seconds = time.perf_counter() - start
    return dict(day=day, kafka_records=kafka_count, day_events=count, unique_events=unique,
                duplicate_events=count - unique, kafka_seconds=round(kafka_seconds, 3),
                elapsed_seconds=round(seconds, 3), events_per_second=round(count / seconds, 2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("day")
    parser.add_argument("--crash-before-commit", action="store_true")
    args = parser.parse_args()
    print(json.dumps(run(args.day, args.crash_before_commit)), flush=True)