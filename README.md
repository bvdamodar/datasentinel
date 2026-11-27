# DataSentinel 🛡️

> **Real-Time DAMA-Aligned Data Quality Monitoring for Enterprise Streaming ETL Pipelines**

[![Python](https://img.shields.io/badge/Python-3.11-blue?logo=python)](https://python.org)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-3.x-black?logo=apachekafka)](https://kafka.apache.org)
[![Apache Spark](https://img.shields.io/badge/PySpark-3.4.3-orange?logo=apachespark)](https://spark.apache.org)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.100+-green?logo=fastapi)](https://fastapi.tiangolo.com)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-blue?logo=postgresql)](https://postgresql.org)
[![Docker](https://img.shields.io/badge/Docker-Compose-blue?logo=docker)](https://docker.com)

---

## 🎯 Project Motto

**"Catch bad data before it corrupts business decisions — in real time, automatically, at enterprise scale."**

Traditional data pipelines discover quality issues *after* data lands in a warehouse — by then, wrong decisions have already been made. DataSentinel intercepts violations *mid-stream*, flags them within **10 seconds**, and surfaces them on a live dashboard — with zero manual intervention.

---

## 📌 About

**DataSentinel** is an M.Tech Cloud Computing dissertation project developed at **BITS Pilani, WILP** (2024MT03535), implemented in the context of enterprise data engineering at **Infosys Limited, Hyderabad**.

It addresses a real industry gap: the absence of a **DAMA-DMBOK-aligned, open-source, streaming data quality framework** that works out-of-the-box on modern cloud-native infrastructure.

The system was validated against the **UK Online Retail II dataset** (1,067,371 real-world records), detecting a **59.4% aggregate defect rate** across 6 DAMA data quality dimensions.

---

## 🏗️ System Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                        DataSentinel Pipeline                        │
│                                                                     │
│  CSV Dataset          Kafka Topic         PySpark              DB   │
│  (1.06M records) ──▶  raw_records  ──▶  Structured   ──▶  PostgreSQL│
│       │                                  Streaming         (Star    │
│  producer.py           Zookeeper         (12 DAMA          Schema)  │
│  --speed fast          + Kafka           Rules)                │    │
│                                               │            db_writer │
│                                         bad_records ──▶  (consumer) │
│                                                                 │   │
│                              FastAPI + WebSocket Dashboard ◀───┘   │
│                              http://127.0.0.1:8080  (3s refresh)   │
└─────────────────────────────────────────────────────────────────────┘
```

**Data Flow:**
1. `producer.py` reads CSV → publishes records to Kafka `raw_records` topic
2. PySpark Structured Streaming consumes `raw_records` → applies 12 DAMA quality rules → publishes violations to `bad_records`
3. `db_writer.py` consumes `bad_records` → persists to PostgreSQL star schema
4. FastAPI dashboard reads PostgreSQL → pushes live stats via WebSocket every 3 seconds

---

## ⭐ DAMA-DMBOK Quality Framework

12 rules (R01–R12) covering all **6 DAMA data quality dimensions**:

| Rule | Dimension | Description | Priority |
|------|-----------|-------------|----------|
| R01 | Completeness | Null CustomerID | 🔴 High |
| R02 | Validity | Negative Quantity (returns/cancellations) | 🔴 High |
| R03 | Validity | Invalid UnitPrice ≤ 0 | 🔴 High |
| R04 | Timeliness | Future InvoiceDate | 🟡 Medium |
| R05 | Consistency | Country not in approved master list | 🟡 Medium |
| R06 | Completeness | Missing StockCode | 🔴 High |
| R07 | Completeness | Missing InvoiceDate | 🟡 Medium |
| R08 | Accuracy | Non-numeric Quantity or UnitPrice | 🔴 High |
| R09 | Uniqueness | Duplicate InvoiceNo + StockCode combination | 🟡 Medium |
| R10 | Validity | StockCode format invalid | 🟢 Low |
| R11 | Accuracy | Description mismatch for same StockCode | 🟢 Low |
| R12 | Timeliness | Record processed beyond acceptable latency window | 🟡 Medium |

---

## 📊 Validated Performance Metrics

| Metric | Measured Value |
|--------|---------------|
| Dataset size | 1,067,371 records |
| Aggregate defect rate | **59.4%** across 6 DAMA dimensions |
| Producer throughput | ~1,020 records/minute |
| End-to-end detection latency | **< 10 seconds** |
| Dashboard WebSocket refresh | **3 seconds** |
| Unit test coverage | **55 tests, 0 failures** |
| Rule detection accuracy | **100%** on known violations |
| Deployment | Single `docker-compose up -d` command |

---

## 🛠️ Tech Stack

| Layer | Technology | Purpose |
|-------|-----------|---------|
| **Message Broker** | Apache Kafka (kafka-python) | Real-time record streaming |
| **Stream Processing** | PySpark 3.4.3 Structured Streaming | DAMA rule evaluation at scale |
| **Coordination** | Apache Zookeeper | Kafka cluster management |
| **Storage** | PostgreSQL 15 (Star Schema) | Violation audit trail |
| **API & Dashboard** | FastAPI + WebSocket | Live monitoring interface |
| **Containerization** | Docker Compose (4 services) | One-command deployment |
| **Language** | Python 3.11 | End-to-end implementation |
| **Testing** | pytest (55 tests) | Unit + integration coverage |
| **Methodology** | Design Science Research (DSR) — Hevner et al. 2004 | Research framework |

---

## 🗄️ Database Schema (Star Schema)

```sql
-- Fact table — every violation is a row
fact_violations (
    id            SERIAL PRIMARY KEY,
    invoice_no    VARCHAR(50),       -- business key
    stock_code    VARCHAR(50),       -- product identifier
    rule_code     VARCHAR(10),       -- R01–R12
    violation_ts  TIMESTAMP,         -- when detected
    raw_record    TEXT               -- full original record (JSON)
)

-- Dimension tables
dim_rule       (rule_code, dimension, description, priority)
dim_time       (time_key, hour, day, month, year)
dim_product    (stock_code, description)
```

---

## 🚀 Quick Start

### Prerequisites
- Docker Desktop (running)
- Python 3.11
- pip packages: `kafka-python`, `pyspark`, `psycopg2-binary`, `fastapi`, `uvicorn`, `pandas`

### 1. Clone the repository
```bash
git clone https://github.com/YourUsername/DataSentinel.git
cd DataSentinel
```

### 2. Install dependencies
```bash
pip install kafka-python pyspark psycopg2-binary fastapi uvicorn pandas pytest
```

### 3. Download dataset
Download **UK Online Retail II** from [Kaggle](https://www.kaggle.com/datasets/mashlyn/online-retail-ii-uci)
Place it at: `data/online_retail_II.csv`

### 4. Start infrastructure (Terminal 1)
```bash
docker-compose up -d
docker ps   # verify 4 containers are Up
```

### 5. Clean slate (optional but recommended)
```bash
docker exec -it datasentinel-postgres psql -U datasentinel -d datasentinel_dw \
  -c "TRUNCATE TABLE fact_violations RESTART IDENTITY;"
```

### 6. Start pipeline components (separate terminals)
```bash
# Terminal 2 — Spark streaming job
python spark_quality_job.py

# Terminal 3 — DB writer (Kafka → PostgreSQL)
python db_writer.py

# Terminal 4 — Producer (CSV → Kafka)
python producer.py --speed fast
```

### 7. View results
- **Live Dashboard:** http://127.0.0.1:8080
- **REST API / Swagger:** http://localhost:8000/docs
- **PostgreSQL direct query:**
```sql
SELECT rule_code, COUNT(*) as violations
FROM fact_violations
GROUP BY rule_code ORDER BY violations DESC;
```

---

## 📡 REST API Endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/api/stats` | GET | Aggregate violation counts by rule and dimension |
| `/api/recent` | GET | Latest 20 violations with invoice_no, stock_code, rule |
| `/ws` | WebSocket | Live push every 3 seconds to dashboard |

---

## 🧪 Running Tests

```bash
pytest tests/ -v
```

Expected output: **55 passed, 0 failed** — covering all 12 DAMA rules with boundary conditions, null handling, and edge cases.

---

## 📂 Project Structure

```
DataSentinel/
├── producer.py              # Kafka producer — CSV → raw_records topic
├── spark_quality_job.py     # PySpark Structured Streaming — 12 DAMA rules
├── db_writer.py             # Kafka consumer — bad_records → PostgreSQL
├── quality_checker.py       # Standalone quality checker (Phase 1 prototype)
├── main.py                  # FastAPI app — REST API + WebSocket dashboard
├── dataset_explore.py       # Baseline static analysis of full dataset
├── debug_bad_records.py     # Diagnostic tool — inspect raw Kafka messages
├── docker-compose.yml       # 4-service infrastructure (Zookeeper, Kafka, PG, Spark)
├── tests/
│   └── test_quality_rules.py  # 55 pytest unit tests
├── data/                    # Place dataset here (not included — see Quick Start)
└── README.md
```

---

## 🔑 Key Design Decisions

**Why Kafka?** Decouples producers from consumers — the pipeline is resilient to downstream slowness. Any number of consumers can read the same stream independently.

**Why PySpark Structured Streaming?** Scales horizontally — the same code runs on a 4-core laptop or a 400-node cluster. Micro-batch processing gives exactly-once semantics for violation detection.

**Why PostgreSQL Star Schema?** Enables OLAP-style queries on violations — slice by dimension, rule, time, or product. Chosen over NoSQL for structured audit trail requirements.

**Why FastAPI + WebSocket?** REST for point-in-time queries; WebSocket for push-based live updates — the right tool for each access pattern.

**Why DAMA-DMBOK?** It is the global standard for data management knowledge. Using it makes the rule set academically rigorous and immediately recognisable to enterprise data governance teams.

---

## 📖 Research Context

- **Methodology:** Design Science Research (DSR) — Hevner, March, Park & Ram (2004)
- **Framework:** DAMA-DMBOK 2nd Edition — 6 quality dimensions, 12 implemented rules
- **Dataset:** UCI / Kaggle UK Online Retail II — real anonymised e-commerce transactions
- **Institution:** BITS Pilani, Work Integrated Learning Programmes (WILP)
- **Program:** M.Tech Cloud Computing — Semester 4 Dissertation
- **Industry context:** Infosys Limited, Hyderabad — enterprise data engineering

---

## 👤 Author

**B V Damodar**
M.Tech Cloud Computing | BITS Pilani WILP | ID: 2024MT03535
Senior Engineer, Infosys Limited, Hyderabad

---

## 📄 License

This project is submitted as an academic dissertation. Code is shared for reference and learning purposes.
