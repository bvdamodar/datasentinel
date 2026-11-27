import json
import sys
import re
from datetime import datetime, timezone
from typing import List, Tuple

try:
    from kafka import KafkaConsumer
except ImportError:
    print("[ERROR] kafka-python not installed.  Run: pip install kafka-python")
    sys.exit(1)

# kafka-python 3.x compatible error import
try:
    from kafka.errors import NoBrokersAvailable
except ImportError:
    try:
        from kafka.errors import KafkaConnectionError as NoBrokersAvailable
    except ImportError:
        NoBrokersAvailable = Exception  # fallback — catches all errors

KAFKA_BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC_RAW      = "raw_records"
TOPIC_BAD      = "bad_records"
GROUP_ID       = "quality-monitor"
PRINT_CLEAN_EVERY = 25    # print a ✅ summary line every N consecutive clean records

# R10: in-memory set to detect duplicates within the current run (batch window)
_seen_invoice_sku: set = set()

# R11: UnitPrice outlier threshold
UNIT_PRICE_MAX = 10_000.0

# R12: max allowed lag in seconds between produced_at and processing time
LAG_THRESHOLD_SECONDS = 60

# ── Valid country master list (ISO / UK Retail II values) ─────────────────────
APPROVED_COUNTRIES = {
    "United Kingdom", "Germany", "France", "EIRE", "Spain",
    "Netherlands", "Belgium", "Switzerland", "Portugal", "Australia",
    "Norway", "Italy", "Channel Islands", "Finland", "Cyprus",
    "Sweden", "Austria", "Denmark", "Japan", "Poland",
    "Israel", "USA", "Hong Kong", "Singapore", "Iceland",
    "Canada", "Greece", "Malta", "United Arab Emirates", "European Community",
    "RSA", "Brazil", "Lebanon", "Lithuania", "West Indies",
    "Korea", "Bahrain", "Czech Republic", "Saudi Arabia", "Nigeria",
    "unspecified",   # lowercase sentinel used in dataset
}

# ── Counters (module-level so tests can inspect) ──────────────────────────────
stats = {
    "total":   0,
    "clean":   0,
    "flagged": 0,
    "by_rule": {f"R{i:02d}": 0 for i in range(1, 13)},
}


# ─────────────────────────────────────────────────────────────────────────────
# DAMA Rule Functions
# Each returns True if the record VIOLATES the rule (should be flagged).
# ─────────────────────────────────────────────────────────────────────────────

def rule_R01_null_customer_id(record: dict) -> bool:
    """R01 Completeness/High — CustomerID must be present and non-empty."""
    cid = record.get("CustomerID", "") or record.get("Customer ID")
    return cid is None or str(cid).strip() in ("", "nan", "None", "NaN")


def rule_R02_negative_quantity(record: dict) -> bool:
    """R02 Validity/High — Quantity must be > 0."""
    try:
        return float(record.get("Quantity", 1)) <= 0
    except (ValueError, TypeError):
        return True


def rule_R03_invalid_unit_price(record: dict) -> bool:
    """R03 Validity/High — UnitPrice must be > 0."""
    price = record.get("UnitPrice") or record.get("Price")
    try:
        return float(price) <= 0
    except (TypeError, ValueError):
        return True


def rule_R04_future_invoice_date(record: dict) -> bool:
    """R04 Timeliness/Medium — InvoiceDate must not be in the future."""
    raw = str(record.get("InvoiceDate", "")).strip()
    if not raw or raw in ("", "nan", "None"):
        return False
    try:
        for fmt in ("%Y-%m-%d %H:%M:%S", "%m/%d/%Y %H:%M", "%Y-%m-%d", "%d/%m/%Y"):
            try:
                dt = datetime.strptime(raw[:19], fmt)
                return dt > datetime.utcnow()
            except ValueError:
                continue
        return False
    except Exception:
        return False


def rule_R05_invalid_country(record: dict) -> bool:
    """R05 Consistency/Medium — Country must be in approved master list."""
    country = str(record.get("Country", "")).strip()
    if not country or country in ("nan", "None", ""):
        return True
    return country not in APPROVED_COUNTRIES


def rule_R06_missing_stock_code(record: dict) -> bool:
    """R06 Completeness/High — StockCode must be present and non-empty."""
    sc = record.get("StockCode", "")
    return not sc or str(sc).strip() in ("", "nan", "None", "NaN", "null")


def rule_R07_missing_description(record: dict) -> bool:
    """R07 Completeness/Low — Description must be present and non-empty."""
    desc = record.get("Description", "")
    return not desc or str(desc).strip() in ("", "nan", "None", "NaN", "null")


def rule_R08_invalid_invoice_format(record: dict) -> bool:
    """R08 Validity/Medium — InvoiceNo must be all digits, or start with 'C' followed by digits."""
    inv = record.get("InvoiceNo") or record.get("Invoice")
    if not inv:
        return True
    return not str(inv).strip().upper().startswith(('C',)) and not str(inv).strip().isdigit() and not (str(inv)[0].isdigit() and len(str(inv).strip()) == 6)


def rule_R09_cancelled_positive_qty(record: dict) -> bool:
    """R09 Consistency/High — A cancelled invoice (InvoiceNo starts with 'C') must not have positive Quantity."""
    inv = record.get("InvoiceNo") or record.get("Invoice")
    qty = record.get("Quantity")
    try:
        return str(inv).strip().upper().startswith("C") and float(qty) > 0
    except (TypeError, ValueError):
        return False


def rule_R10_duplicate_invoice_sku(record: dict) -> bool:
    """R10 Uniqueness/Medium — InvoiceNo + StockCode combination must be unique within the batch.

    Note: stateless per-record check using a module-level set.
    The set is cleared between consumer runs (process restart).
    In Spark Structured Streaming, this acts as within-micro-batch dedup.
    """
    inv = str(record.get("InvoiceNo", "")).strip()
    sku = str(record.get("StockCode", "")).strip()
    if not inv or not sku:
        return False
    key = f"{inv}|{sku}"
    if key in _seen_invoice_sku:
        return True
    _seen_invoice_sku.add(key)
    return False


def rule_R11_unit_price_outlier(record: dict) -> bool:
    """R11 Accuracy/Medium — UnitPrice must not exceed the outlier threshold (10,000)."""
    price = record.get("UnitPrice") or record.get("Price")
    try:
        return float(price) > 10000
    except (TypeError, ValueError):
        return False


def rule_R12_stream_lag(record: dict) -> bool:
    """R12 Timeliness/Medium — produced_at lag must be ≤ 60 seconds from processing time.

    The producer stamps each record with 'produced_at' (ISO-8601 UTC).
    If the field is missing or unparseable, the rule is skipped (returns False).
    """
    produced_raw = str(record.get("produced_at", "")).strip()
    if not produced_raw or produced_raw in ("", "nan", "None"):
        return False
    try:
        # Support both with and without timezone suffix
        for fmt in ("%Y-%m-%dT%H:%M:%S.%f", "%Y-%m-%dT%H:%M:%S",
                    "%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
            try:
                produced_dt = datetime.strptime(produced_raw[:26], fmt)
                lag = (datetime.utcnow() - produced_dt).total_seconds()
                return lag > LAG_THRESHOLD_SECONDS
            except ValueError:
                continue
        return False
    except Exception:
        return False


# ── Rule registry — order matters for reporting ───────────────────────────────
RULES = [
    ("R01", "Null CustomerID (Completeness/High)",              rule_R01_null_customer_id),
    ("R02", "Negative Quantity (Validity/High)",                rule_R02_negative_quantity),
    ("R03", "Invalid UnitPrice ≤ 0 (Validity/High)",            rule_R03_invalid_unit_price),
    ("R04", "Future InvoiceDate (Timeliness/Medium)",           rule_R04_future_invoice_date),
    ("R05", "Invalid Country (Consistency/Medium)",             rule_R05_invalid_country),
    ("R06", "Missing StockCode (Completeness/High)",            rule_R06_missing_stock_code),
    ("R07", "Missing Description (Completeness/Low)",           rule_R07_missing_description),
    ("R08", "Invalid InvoiceNo Format (Validity/Medium)",       rule_R08_invalid_invoice_format),
    ("R09", "Cancelled Invoice +ve Qty (Consistency/High)",     rule_R09_cancelled_positive_qty),
    ("R10", "Duplicate InvoiceNo+SKU (Uniqueness/Medium)",      rule_R10_duplicate_invoice_sku),
    ("R11", "UnitPrice Outlier >10k (Accuracy/Medium)",         rule_R11_unit_price_outlier),
    ("R12", "Stream Lag >60s (Timeliness/Medium)",              rule_R12_stream_lag),
]


def check_quality(record: dict) -> List[Tuple[str, str]]:
    """
    Run all 12 DAMA rules against a single record.

    Returns:
        List of (rule_id, reason) tuples for every rule violated.
        Empty list → record is CLEAN.

    Imported by:
        - spark_quality_job.py  (PySpark UDF)
        - tests/test_quality_rules.py
    """
    violations = []
    for rule_id, reason, fn in RULES:
        if fn(record):
            violations.append((rule_id, reason))
    return violations


# ─────────────────────────────────────────────────────────────────────────────
# Output formatting
# ─────────────────────────────────────────────────────────────────────────────

def fmt_record_id(record: dict) -> str:
    inv   = record.get("InvoiceNo",   "?")
    cid   = record.get("CustomerID",  "?")
    sku   = record.get("StockCode",   "?")
    return f"Inv={inv} CID={cid} SKU={sku}"


def print_flagged(record: dict, violations: List[Tuple[str, str]]):
    ts      = datetime.now().strftime("%H:%M:%S")
    rid     = fmt_record_id(record)
    qty     = record.get("Quantity",  "?")
    price   = record.get("UnitPrice", "?")
    country = record.get("Country",   "?")
    for rule_id, reason in violations:
        print(
            f"[{ts}] 🚨 FLAGGED [{rule_id}] {reason}\n"
            f"          Record → {rid}  Qty={qty}  Price={price}  Country={country}"
        )


def print_clean_batch(count: int):
    ts = datetime.now().strftime("%H:%M:%S")
    print(f"[{ts}] ✅ CLEAN  — {count} consecutive records passed all {len(RULES)} quality rules")


def print_banner():
    print(f"\n{'='*65}")
    print(f"  DataSentinel — Quality Checker  |  DAMA Rules R01–R12")
    print(f"  Consuming from : '{TOPIC_RAW}'")
    print(f"  Broker         : {KAFKA_BOOTSTRAP_SERVERS[0]}")
    print(f"  Group ID       : {GROUP_ID}")
    print(f"  Rules active   : {len(RULES)}")
    for rule_id, reason, _ in RULES:
        print(f"    [{rule_id}] {reason}")
    print(f"{'='*65}")
    print(f"  Waiting for records... (run inject_bad.py in a new terminal)")
    print(f"  Press Ctrl+C to stop and see summary.")
    print(f"{'='*65}\n")


def print_summary():
    print(f"\n{'='*65}")
    print(f"  DataSentinel — Session Summary")
    print(f"{'='*65}")
    print(f"  Total records  : {stats['total']:,}")
    print(f"  Clean          : {stats['clean']:,}  "
          f"({stats['clean']/max(stats['total'],1)*100:.1f}%)")
    print(f"  Flagged        : {stats['flagged']:,}  "
          f"({stats['flagged']/max(stats['total'],1)*100:.1f}%)")
    print(f"\n  Violations by rule:")
    for rule_id, count in stats["by_rule"].items():
        if count > 0:
            print(f"    [{rule_id}]  {count:>5,} violations")
    print(f"{'='*65}\n")


# ─────────────────────────────────────────────────────────────────────────────
# Main consumer loop
# ─────────────────────────────────────────────────────────────────────────────

def main():
    print_banner()

    try:
        consumer = KafkaConsumer(
            TOPIC_RAW,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            group_id=GROUP_ID,
            auto_offset_reset="earliest",
            enable_auto_commit=True,
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            consumer_timeout_ms=-1,
            api_version=(2, 6, 0),
        )
        print(f"[INFO] Consumer connected. Listening on topic: {TOPIC_RAW}\n")
    except NoBrokersAvailable:
        print("[ERROR] Cannot connect to Kafka. Is docker-compose running?")
        print("        Run: docker-compose up -d && docker ps")
        sys.exit(1)

    clean_streak = 0

    try:
        for message in consumer:
            record = message.value
            stats["total"] += 1

            violations = check_quality(record)

            if violations:
                if clean_streak > 0:
                    print_clean_batch(clean_streak)
                    clean_streak = 0

                stats["flagged"] += 1
                for rule_id, _ in violations:
                    if rule_id in stats["by_rule"]:
                        stats["by_rule"][rule_id] += 1

                print_flagged(record, violations)

            else:
                stats["clean"] += 1
                clean_streak += 1

                if clean_streak % PRINT_CLEAN_EVERY == 0:
                    print_clean_batch(clean_streak)

    except KeyboardInterrupt:
        print("\n[INFO] Quality checker stopped by user (Ctrl+C).")
    finally:
        consumer.close()
        print_summary()


if __name__ == "__main__":
    main()