"""Build deterministic synthetic order and payment messages."""
import argparse
import json
from collections import Counter
from datetime import date

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka import KafkaException

from reconcile.kafka_io import BOOTSTRAP, TOPIC


def fixture(day, orders):
    expected = Counter()
    records = []
    for index in range(orders):
        order_id = f"{day}-{index:06}"
        amount = 1000 + index % 2000
        kind = index % 50
        order = dict(business_day=day, order_id=order_id, amount_minor=amount, currency="USD",
                     event_id="o-" + order_id, kind="order")
        payment = dict(order, event_id="p-" + order_id, kind="payment")
        if kind != 1:
            records.append(order)
        if kind != 0:
            if kind == 2:
                payment["amount_minor"] += 1
            if kind == 3:
                payment["currency"] = "MXN"
            records.append(payment)
        expected[{0: "missing_payment", 1: "missing_order",
                  2: "amount_mismatch", 3: "currency_mismatch"}.get(kind, "matched")] += 1
    return records, expected


def produce(records):
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    try:
        admin.create_topics([NewTopic(TOPIC, 3, 1)])[TOPIC].result(timeout=20)
    except KafkaException as error:
        if error.args[0].name() != "TOPIC_ALREADY_EXISTS":
            raise
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "enable.idempotence": True})
    errors = []

    def delivered(error, _message):
        if error is not None:
            errors.append(str(error))

    for record in records:
        producer.produce(TOPIC, key=record["order_id"], value=json.dumps(record), on_delivery=delivered)
        producer.poll(0)
    if producer.flush(30) or errors:
        raise RuntimeError(f"Kafka did not acknowledge all fixture records: {errors[:3]}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("day", type=date.fromisoformat)
    parser.add_argument("--orders", type=int, default=20_000, choices=range(1, 50_001), metavar="1..50000")
    parser.add_argument("--phase", choices=("base", "late", "conflict"), default="base")
    args = parser.parse_args()
    day = args.day.isoformat()
    events, expected = fixture(day, args.orders)
    if args.phase == "base":
        copies = events[::10]
        produce([*events, *copies])
        print(json.dumps(dict(unique=len(events), duplicates=len(copies), expected=expected)))
    elif args.phase == "late":
        # A late payment fixes the first missing payment. Re-deliver it once.
        first_order = events[0]
        payment = dict(first_order, event_id="p-" + first_order["order_id"], kind="payment")
        produce([payment, payment])
    else:
        conflicting = dict(events[0], amount_minor=events[0]["amount_minor"] + 100)
        produce([conflicting])


if __name__ == "__main__":
    main()