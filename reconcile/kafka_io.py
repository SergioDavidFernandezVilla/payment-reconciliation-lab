"""Read a fixed bounded Kafka window and preserve its offsets for audit."""
import json
import os
import time
from uuid import uuid4

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition


BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.environ.get("RECONCILIATION_TOPIC", "reconciliation.events.v1")


def extract(destination, max_records=250_000):
    client = Consumer({
        "bootstrap.servers": BOOTSTRAP, "group.id": "reconcile-" + uuid4().hex,
        "enable.auto.commit": False, "enable.partition.eof": True,
    })
    try:
        metadata = client.list_topics(TOPIC, timeout=10).topics[TOPIC]
        if metadata.error is not None:
            raise KafkaException(metadata.error)
        ranges = {
            partition: client.get_watermark_offsets(TopicPartition(TOPIC, partition), timeout=10)
            for partition in sorted(metadata.partitions)
        }
        if not ranges or any(low != 0 for low, _ in ranges.values()):
            raise RuntimeError("Full-day rebuild requires the complete dedicated Kafka topic")
        size = sum(high - low for low, high in ranges.values())
        if size > max_records:
            raise ValueError(f"Kafka window exceeds the local limit of {max_records} records")
        pending = {p for p, (low, high) in ranges.items() if low < high}
        client.assign([TopicPartition(TOPIC, p, ranges[p][0]) for p in sorted(pending)])
        count = 0
        deadline = time.monotonic() + 120
        with destination.open("wb") as output:
            while pending:
                if time.monotonic() > deadline:
                    raise TimeoutError("Timed out reading the captured Kafka window")
                message = client.poll(0.5)
                if message is None:
                    continue
                partition = message.partition()
                if partition not in pending:
                    continue
                end = ranges[partition][1]
                if message.error():
                    if message.error().code() != KafkaError._PARTITION_EOF:
                        raise KafkaException(message.error())
                    if message.offset() >= end:
                        pending.remove(partition)
                    continue
                if message.offset() < end:
                    # Use one JSON record per line after normalizing the JSON envelope.
                    obj = json.loads(message.value())
                    if not isinstance(obj, dict):
                        raise ValueError("Kafka event must be a JSON object")
                    output.write(json.dumps(obj, separators=(",", ":")).encode() + b"\n")
                    count += 1
                if message.offset() + 1 >= end:
                    pending.remove(partition)
        if count != size:
            raise RuntimeError(f"Incomplete Kafka window: expected {size}, read {count}")
        return ranges, count
    finally:
        client.close()