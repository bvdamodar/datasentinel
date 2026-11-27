import json
import time
import sys
import argparse
from datetime import datetime, timedelta

try:
    from kafka import KafkaProducer
    from kafka.errors import KafkaError
except ImportError:
    print("[ERROR] kafka-python not installed.  Run: pip install kafka-python")
    sys.exit(1)

KAFKA_BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC_RAW = "raw_records"
INJECT_DELAY = 0.5    # seconds between injected records (so checker output is readable)

FUTURE_DATE = (datetime.utcnow() + timedelta(days=30)).strftime("%Y-%m-%d %H:%M:%S")


BAD_RECORDS = [
    {
        "_inject_id":    "BAD001",
        "_expected_rule": "R01",
        "_description":  "CustomerID is empty — violates DAMA Completeness rule",
        "InvoiceNo":    "BAD001",
        "StockCode":    "85123A",
        "Description":  "WHITE HANGING HEART T-LIGHT HOLDER",
        "Quantity":     "6",
        "InvoiceDate":  "2011-01-12 08:26:00",
        "UnitPrice":    "2.55",
        "CustomerID":   "",          # ← VIOLATION: empty CustomerID
        "Country":      "United Kingdom",
        "produced_at":  datetime.utcnow().isoformat() + "Z",
    },
    {
        # ── BAD002 ─ R02: Negative Quantity (Validity/High) ──────────────────
        "_inject_id":    "BAD002",
        "_expected_rule": "R02",
        "_description":  "Quantity is -3 — likely a return/cancellation, violates Validity",
        "InvoiceNo":    "BAD002",
        "StockCode":    "71053",
        "Description":  "WHITE METAL LANTERN",
        "Quantity":     "-3",        # ← VIOLATION: negative quantity
        "InvoiceDate":  "2011-01-12 08:28:00",
        "UnitPrice":    "3.39",
        "CustomerID":   "17850",
        "Country":      "United Kingdom",
        "produced_at":  datetime.utcnow().isoformat() + "Z",
    },
    {
        # ── BAD003 ─ R03: Invalid UnitPrice ≤ 0 (Validity/High) ──────────────
        "_inject_id":    "BAD003",
        "_expected_rule": "R03",
        "_description":  "UnitPrice is 0.00 — invalid price, violates Validity",
        "InvoiceNo":    "BAD003",
        "StockCode":    "84406B",
        "Description":  "CREAM CUPID HEARTS COAT HANGER",
        "Quantity":     "8",
        "InvoiceDate":  "2011-01-12 08:34:00",
        "UnitPrice":    "0.00",      # ← VIOLATION: price is zero
        "CustomerID":   "13047",
        "Country":      "United Kingdom",
        "produced_at":  datetime.utcnow().isoformat() + "Z",
    },
    {
        # ── BAD004 ─ R04: Future InvoiceDate (Timeliness/Medium) ─────────────
        "_inject_id":    "BAD004",
        "_expected_rule": "R04",
        "_description":  "InvoiceDate is 30 days in the future — violates Timeliness",
        "InvoiceNo":    "BAD004",
        "StockCode":    "22752",
        "Description":  "SET 7 BABUSHKA NESTING BOXES",
        "Quantity":     "2",
        "InvoiceDate":  FUTURE_DATE,  # ← VIOLATION: future date
        "UnitPrice":    "7.65",
        "CustomerID":   "12583",
        "Country":      "France",
        "produced_at":  datetime.utcnow().isoformat() + "Z",
    },
    {
        # ── BAD005 ─ R01 + R02 MULTI-VIOLATION ───────────────────────────────
        "_inject_id":    "BAD005",
        "_expected_rule": "R01+R02",
        "_description":  "Both CustomerID null AND negative quantity — two simultaneous violations",
        "InvoiceNo":    "BAD005",
        "StockCode":    "21730",
        "Description":  "GLASS STAR FROSTED T-LIGHT HOLDER",
        "Quantity":     "-10",       # ← VIOLATION 1: negative quantity (R02)
        "InvoiceDate":  "2011-01-12 09:01:00",
        "UnitPrice":    "4.25",
        "CustomerID":   "",          # ← VIOLATION 2: null CustomerID (R01)
        "Country":      "Germany",
        "produced_at":  datetime.utcnow().isoformat() + "Z",
    },
]

# ── Inject 2 CLEAN records to confirm checker passes valid data ──────────
CLEAN_RECORDS = [
    {
        "_inject_id":   "CLEAN001",
        "_description": "Perfectly valid record — should pass all rules",
        "InvoiceNo":    "536365",
        "StockCode":    "85123A",
        "Description":  "WHITE HANGING HEART T-LIGHT HOLDER",
        "Quantity":     "6",
        "InvoiceDate":  "2010-12-01 08:26:00",
        "UnitPrice":    "2.55",
        "CustomerID":   "17850",
        "Country":      "United Kingdom",
        "produced_at":  datetime.utcnow().isoformat() + "Z",
    },
    {
        "_inject_id":   "CLEAN002",
        "_description": "Another valid record from France",
        "InvoiceNo":    "536366",
        "StockCode":    "22633",
        "Description":  "HAND WARMER UNION JACK",
        "Quantity":     "3",
        "InvoiceDate":  "2010-12-01 09:15:00",
        "UnitPrice":    "1.85",
        "CustomerID":   "12583",
        "Country":      "France",
        "produced_at":  datetime.utcnow().isoformat() + "Z",
    },
]


def create_producer() -> KafkaProducer:
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
            acks="all",
        )
        print(f"[INFO] Connected to Kafka: {KAFKA_BOOTSTRAP_SERVERS[0]}\n")
        return producer
    except Exception as exc:
        print(f"[ERROR] Cannot connect to Kafka: {exc}")
        print("        Run: docker-compose up -d && docker ps")
        sys.exit(1)


def inject(producer: KafkaProducer, records: list, label: str):
    """Send a list of records to Kafka with a short delay between each."""
    for record in records:
        inject_id = record.get("_inject_id", "?")
        expected  = record.get("_expected_rule", "PASS")
        desc      = record.get("_description", "")

        # Strip internal meta-keys before sending
        payload = {k: v for k, v in record.items() if not k.startswith("_")}

        producer.send(TOPIC_RAW, value=payload)
        print(
            f"  → Sent {inject_id:<10}  expected: {expected:<8}  | {desc}"
        )
        time.sleep(INJECT_DELAY)


def main():
    parser = argparse.ArgumentParser(description="DataSentinel Bad Record Injector")
    parser.add_argument(
        "--repeat", type=int, default=1,
        help="How many times to inject the full set of bad records (default: 1)"
    )
    parser.add_argument(
        "--no-clean", action="store_true",
        help="Skip injecting the 2 clean control records"
    )
    args = parser.parse_args()

    producer = create_producer()

    print(f"{'='*65}")
    print(f"  DataSentinel — Bad Record Injector")
    print(f"  Topic   : {TOPIC_RAW}")
    print(f"  Broker  : {KAFKA_BOOTSTRAP_SERVERS[0]}")
    print(f"  Repeats : {args.repeat}")
    print(f"{'='*65}\n")

    for run in range(1, args.repeat + 1):
        if args.repeat > 1:
            print(f"── Run {run}/{args.repeat} ─────────────────────────────────")

        print("📤 Injecting CLEAN control records (should show ✅ in checker):")
        if not args.no_clean:
            inject(producer, CLEAN_RECORDS, "CLEAN")

        print("\n📤 Injecting BAD records (should show 🚨 FLAGGED in checker):")
        inject(producer, BAD_RECORDS, "BAD")

        if run < args.repeat:
            print()

    producer.flush()
    producer.close()

    print(f"\n{'='*65}")
    print(f"  Injection complete.")
    print(f"  Check your quality_checker.py terminal for 🚨 FLAGGED alerts.")
    print(f"")
    print(f"  Expected alerts:")
    print(f"    BAD001 → 🚨 [R01] Null CustomerID")
    print(f"    BAD002 → 🚨 [R02] Negative Quantity")
    print(f"    BAD003 → 🚨 [R03] Invalid UnitPrice")
    print(f"    BAD004 → 🚨 [R04] Future InvoiceDate")
    print(f"    BAD005 → 🚨 [R01] + [R02] Multi-violation")
    print(f"{'='*65}\n")


if __name__ == "__main__":
    main()