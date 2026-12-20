"""Read benchmark observations from PostgreSQL without exporting event rows."""
import argparse
import hashlib
import json

import psycopg


def read(day):
    with psycopg.connect("") as connection, connection.cursor() as cursor:
        cursor.execute("""
            SELECT input_events, unique_events FROM staging.runs WHERE business_day = %s
        """, (day,))
        input_count, unique_count = cursor.fetchone()
        cursor.execute("""
            SELECT order_id, kind, amount_minor, currency, event_id
              FROM staging.events WHERE business_day = %s ORDER BY event_id
        """, (day,))
        staged = cursor.fetchall()
        cursor.execute("""
            SELECT order_id, due_minor, paid_minor, status
              FROM analytics.reconciled_orders WHERE business_day = %s ORDER BY order_id
        """, (day,))
        marts = cursor.fetchall()
        cursor.execute("""
            SELECT status, count(*) FROM analytics.reconciled_orders
             WHERE business_day = %s GROUP BY status
        """, (day,))
        return dict(input_events=input_count, unique_events=unique_count,
                    categories=dict(cursor.fetchall()),
                    digest=hashlib.sha256(repr((staged, marts)).encode()).hexdigest())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("day")
    print(json.dumps(read(parser.parse_args().day)))