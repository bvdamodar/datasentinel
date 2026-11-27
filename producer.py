import json
import time
import sys
import argparse
import os
from datetime import datetime

try:
    import pandas as pd
except ImportError:
    print("[ERROR] pandas not installed.  Run: pip install pandas")
    sys.exit(1)

try:
    from kafka import KafkaProducer
    from kafka.errors import KafkaError
except ImportError:
    print("[ERROR] kafka-python not installed.  Run: pip install kafka-python")
    sys.exit(1)

# ── Configuration ─────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC_RAW            = "raw_records"
DEMO_RECORD_LIMIT    = 5_000
SLEEP_INTERVAL       = 0.12   # 0.12 s → ~500 records/min
PRINT_EVERY          = 100
CONNECT_RETRY_SECS   = 5
CONNECT_MAX_RETRIES  = 6

# ── CSV search paths ──────────────────────────────────────────────────────────
CSV_CANDIDATES = [
    "data/online_retail_II.csv",
    "data/online_retail_II.xlsx",
    "online_retail_II.csv",
    os.path.expanduser("~/Downloads/online_retail_II.csv"),
]


def find_dataset() -> str | None:
    for path in CSV_CANDIDATES:
        if os.path.exists(path):
            return path
    return None


def load_dataset(path: str, demo: bool) -> "pd.DataFrame":
    print(f"[INFO] Loading dataset from: {path}")
    ext = os.path.splitext(path)[1].lower()

    if ext == ".xlsx":
        print("[INFO] Detected .xlsx — loading both sheets …")
        try:
            df1 = pd.read_excel(path, sheet_name="Year 2009-2010", dtype=str)
            df2 = pd.read_excel(path, sheet_name="Year 2010-2011", dtype=str)
            df  = pd.concat([df1, df2], ignore_index=True)
        except Exception:
            df = pd.read_excel(path, dtype=str)
    else:
        df = pd.read_csv(path, dtype=str, encoding="utf-8", low_memory=False)

    print(f"[INFO] Dataset loaded: {len(df):,} total records")

    if demo:
        df = df.head(DEMO_RECORD_LIMIT)
        print(f"[INFO] DEMO MODE — streaming first {DEMO_RECORD_LIMIT:,} records")
    else:
        print(f"[INFO] FULL MODE — streaming all {len(df):,} records")

    return df


def create_producer() -> KafkaProducer:
    for attempt in range(1, CONNECT_MAX_RETRIES + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
                acks="all",
                retries=3,
                request_timeout_ms=30_000,
            )
            # In kafka-python 3.x the connection is lazy; send a metadata
            # request to confirm the broker is actually reachable.
            producer.bootstrap_connected()
            print(f"[INFO] Connected to Kafka at {KAFKA_BOOTSTRAP_SERVERS}")
            return producer

        except Exception as exc:
            err_msg = str(exc).lower()
            broker_down = any(
                kw in err_msg
                for kw in ("no brokers", "nobrokersavailable", "connection refused",
                           "failed to connect", "timed out", "nodataerror")
            )
            if broker_down and attempt < CONNECT_MAX_RETRIES:
                print(
                    f"[WARN] Kafka not reachable (attempt {attempt}/{CONNECT_MAX_RETRIES}): "
                    f"{exc}\n"
                    f"       Retrying in {CONNECT_RETRY_SECS}s … "
                    f"(Is 'docker-compose up -d' running?)"
                )
                time.sleep(CONNECT_RETRY_SECS)
            else:
                print(f"[ERROR] Could not connect to Kafka: {exc}")
                print("        Run:  docker-compose up -d")
                print("        Then: docker ps   (confirm containers are Up)")
                raise


def record_to_dict(row: "pd.Series") -> dict:
    """Normalise a DataFrame row to the canonical DataSentinel record schema."""
    return {
        "InvoiceNo":   str(row.get("Invoice",    row.get("InvoiceNo",  ""))).strip(),
        "StockCode":   str(row.get("StockCode",  "")).strip(),
        "Description": str(row.get("Description","")).strip(),
        "Quantity":    str(row.get("Quantity",   "")).strip(),
        "InvoiceDate": str(row.get("InvoiceDate","")).strip(),
        "UnitPrice":   str(row.get("Price",      row.get("UnitPrice",  ""))).strip(),
        "CustomerID":  str(row.get("Customer ID",row.get("CustomerID", ""))).strip(),
        "Country":     str(row.get("Country",    "")).strip(),
        "produced_at": datetime.utcnow().isoformat() + "Z",
    }


def stream_records(df: "pd.DataFrame", producer: KafkaProducer, sleep: float):
    total      = len(df)
    sent       = 0
    errors     = 0
    start_time = time.time()

    print(f"\n{'='*60}")
    print(f"  DataSentinel Producer — Streaming to '{TOPIC_RAW}'")
    print(f"  Records to send : {total:,}")
    print(f"  Rate            : {60/sleep:.0f} rec/min  ({sleep}s delay)")
    print(f"  Broker          : {KAFKA_BOOTSTRAP_SERVERS[0]}")
    print(f"  Started at      : {datetime.now().strftime('%H:%M:%S')}")
    print(f"{'='*60}\n")

    for idx, row in df.iterrows():
        record = record_to_dict(row)
        try:
            producer.send(TOPIC_RAW, value=record)
            sent += 1
        except KafkaError as exc:
            errors += 1
            print(f"[ERROR] Send failed (row {idx}): {exc}")
            continue

        if sent % PRINT_EVERY == 0:
            elapsed = time.time() - start_time
            rate    = sent / elapsed * 60 if elapsed > 0 else 0
            pct     = sent / total * 100
            print(
                f"[{datetime.now().strftime('%H:%M:%S')}] "
                f"Sent: {sent:>6,}/{total:,}  ({pct:5.1f}%)  "
                f"Rate: {rate:>6.0f} rec/min  "
                f"Last → InvoiceNo={record['InvoiceNo']}  "
                f"CustomerID={record['CustomerID']}  "
                f"Qty={record['Quantity']}  "
                f"Price={record['UnitPrice']}"
            )

        time.sleep(sleep)

    producer.flush()
    elapsed = time.time() - start_time
    print(f"\n{'='*60}")
    print(f"  Streaming complete!")
    print(f"  Sent    : {sent:,} records")
    print(f"  Errors  : {errors}")
    print(f"  Duration: {elapsed:.1f}s  ({elapsed/60:.1f} min)")
    print(f"  Avg rate: {sent/elapsed*60:.0f} rec/min")
    print(f"{'='*60}\n")


def main():
    parser = argparse.ArgumentParser(description="DataSentinel Kafka Producer")
    parser.add_argument("--full",  action="store_true",
                        help="Stream full dataset (default: first 5000 records)")
    parser.add_argument("--speed", choices=["slow", "normal", "fast"], default="normal",
                        help="slow=250/min  normal=500/min  fast=1000/min")
    args = parser.parse_args()

    speed_map = {"slow": 0.24, "normal": 0.12, "fast": 0.06}
    sleep     = speed_map[args.speed]

    path = find_dataset()
    if not path:
        print("[ERROR] Dataset not found. Searched:")
        for p in CSV_CANDIDATES:
            print(f"         {p}")
        print("\nDownload: https://www.kaggle.com/datasets/mashlyn/online-retail-ii-uci")
        print("Place CSV in: datasentinel/data/online_retail_II.csv")
        sys.exit(1)

    df       = load_dataset(path, demo=not args.full)
    producer = create_producer()

    try:
        stream_records(df, producer, sleep)
    except KeyboardInterrupt:
        print("\n[INFO] Producer stopped by user (Ctrl+C)")
        producer.flush()
    finally:
        producer.close()
        print("[INFO] Kafka producer closed.")


if __name__ == "__main__":
    main()