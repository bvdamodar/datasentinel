import os

os.environ["JAVA_HOME"] = r"C:\Program Files\Eclipse Adoptium\jdk-11.0.32.101-hotspot"
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["JAVA"]  = r"C:\Program Files\Eclipse Adoptium\jdk-11.0.32.101-hotspot\bin\java.exe"

_raw_path = os.environ.get("PATH", "")
_clean_path = os.pathsep.join(
    p for p in _raw_path.split(os.pathsep)
    if "jre-21" not in p.lower()
)
os.environ["PATH"] = (
    r"C:\Windows\System32"
    + os.pathsep
    + r"C:\Windows"
    + os.pathsep
    + r"E:\spark\bin"
    + os.pathsep
    + r"C:\hadoop\bin"
    + os.pathsep
    + r"C:\Program Files\Eclipse Adoptium\jdk-11.0.32.101-hotspot\bin"
    + os.pathsep
    + _clean_path
)
os.environ["PYSPARK_PYTHON"]        = r"C:\Users\DELL\AppData\Local\Programs\Python\Python311\python.exe"
os.environ["PYSPARK_DRIVER_PYTHON"] = r"C:\Users\DELL\AppData\Local\Programs\Python\Python311\python.exe"
CHECKPOINT_BASE = r"E:\It's_Your_Time\4-M.Tech\3-Material\Sem-4\PROJECT\checkpoints"

import pyspark
os.environ["SPARK_HOME"] = r"E:\spark"

import sys
import json

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, udf, current_timestamp, size
from pyspark.sql.types import (
    StructType, StringType, ArrayType
)

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from quality_checker import check_quality

SCHEMA = (
    StructType()
    .add("InvoiceNo",   StringType())
    .add("StockCode",   StringType())
    .add("Description", StringType())
    .add("Quantity",    StringType())
    .add("InvoiceDate", StringType())
    .add("UnitPrice",   StringType())
    .add("CustomerID",  StringType())
    .add("Country",     StringType())
    .add("produced_at", StringType())
)

@udf(returnType=ArrayType(StringType()))
def run_quality_rules(record_json: str):
    if record_json is None:
        return ["PARSE_ERROR"]
    try:
        record = json.loads(record_json)
        violations = check_quality(record)
        # Return only rule_id strings, NOT tuples
        return [rule_id for rule_id, reason in violations]
    except Exception as exc:
        return [f"PARSE_ERROR: {str(exc)[:80]}"]

import pyspark.java_gateway as _jg
import subprocess
print("Java executable:", subprocess.run(["where.exe", "java"], capture_output=True, text=True).stdout.strip())
print("JAVA_HOME:", os.environ.get("JAVA_HOME"))
print("PATH starts with:", os.environ.get("PATH","")[:120])

def main():
    spark = (
        SparkSession.builder
        .appName("DataSentinel-QualityStream")
        .master("local[*]")                   # use all local CPU cores
        .config("spark.sql.shuffle.partitions", "4")
        # Kafka connector — version must match pyspark==3.4.3
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.3"
        )
        # Checkpoint dirs on Windows — use forward slashes inside the string
        .config("spark.sql.streaming.checkpointLocation", CHECKPOINT_BASE)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    print("✓ SparkSession started successfully")

    # ── Read from Kafka raw_records topic ─────────────────────────────────
    raw_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("subscribe", "raw_records")
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # ── Parse JSON and apply quality rules ────────────────────────────────
    parsed_df = (
        raw_df
        .selectExpr("CAST(value AS STRING) AS record_json")
        .withColumn("data",        from_json(col("record_json"), SCHEMA))
        .withColumn("violations",  run_quality_rules(col("record_json")))
        .withColumn("processed_at", current_timestamp())
        # Flatten key fields for easy inspection
        .select(
            col("record_json"),
            col("violations"),
            col("processed_at"),
            col("data.InvoiceNo").alias("InvoiceNo"),
            col("data.CustomerID").alias("CustomerID"),
        )
    )

    # ── Split into clean and bad streams ─────────────────────────────────
    clean_df = parsed_df.filter(size(col("violations")) == 0)
    bad_df   = parsed_df.filter(size(col("violations"))  > 0)

    # ── Write clean records to Kafka clean_records topic ─────────────────
    clean_query = (
        clean_df
        .selectExpr("to_json(struct(*)) AS value")
        .writeStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("topic", "clean_records")
        .option("checkpointLocation", CHECKPOINT_BASE + r"\clean")
        .outputMode("append")
        .start()
    )

    # ── Write bad records to Kafka bad_records topic ──────────────────────
    bad_query = (
        bad_df
        .selectExpr("to_json(struct(*)) AS value")
        .writeStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("topic", "bad_records")
        .option("checkpointLocation", CHECKPOINT_BASE + r"\bad")
        .outputMode("append")
        .start()
    )

    # ── Also print bad records to console for demo / screenshot ──────────
    console_query = (
        bad_df
        .select("InvoiceNo", "CustomerID", "violations", "processed_at")
        .writeStream
        .format("console")
        .option("truncate", "false")
        .option("numRows", "20")
        .outputMode("append")
        .start()
    )

    print("✓ Streaming queries started — waiting for data from Kafka...")
    print("  Clean  → topic: clean_records")
    print("  Bad    → topic: bad_records  (also printed to console)")
    print("  Press Ctrl+C to stop.\n")

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()