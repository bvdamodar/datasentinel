import json
import psycopg2
from kafka import KafkaConsumer
from datetime import datetime

conn = psycopg2.connect(
    host="localhost",
    port=5432,
    dbname="datasentinel_dw",
    user="datasentinel",
    password="datasentinel123"
)
cur = conn.cursor()
print("✓ Connected to PostgreSQL")

consumer = KafkaConsumer(
    "bad_records",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="latest",
    group_id="db_writer",
    value_deserializer=None # receive raw bytes
)
print("✓ Connected to Kafka topic: bad_records")
print("  Waiting for violation messages...\n")


for msg in consumer:
    try:
        raw_bytes = msg.value
        if raw_bytes is None:
            continue

        outer = json.loads(raw_bytes.decode("utf-8"))

        # 1. Parse the nested record_json string
        inner_str = outer.get("record_json", "")
        try:
            inner = json.loads(inner_str) if inner_str else {}
        except json.JSONDecodeError:
            inner = {}

        # 2. Extract fields — prefer top-level, fall back to inner record
        violations = outer.get("violations", [])
        invoice_no = (outer.get("InvoiceNo") or inner.get("InvoiceNo") or "UNKNOWN").strip()
        stock_code = (inner.get("StockCode") or inner.get("stock_code") or "UNKNOWN").strip()

        if not violations:
            continue

        inserted = 0
        for v in violations:
            cur.execute("""
                INSERT INTO fact_violations
                  (invoice_no, stock_code, rule_code, violation_ts, raw_record)
                VALUES (%s, %s, %s, %s, %s)
            """, (
                str(invoice_no)[:50],
                str(stock_code)[:50],
                str(v)[:50],
                datetime.utcnow(),
                json.dumps(outer)[:4000]
            ))
            inserted += 1

        conn.commit()
        print(f"  ✓ {inserted} violation(s) | "
              f"InvoiceNo={invoice_no} | StockCode={stock_code} | Rules={violations}")

    except json.JSONDecodeError as e:
        print(f"  ✗ JSON decode error: {e}")
        continue
    except psycopg2.Error as e:
        print(f"  ✗ DB error: {e}")
        conn.rollback()
        continue
    except Exception as e:
        print(f"  ✗ Unexpected error: {e}")
        continue