# Multi-Pipeline ETL and Reporting Framework: NASA HTTP Server Log Analytics

**Course:** DAS 839 – NoSQL Systems  
**Project:** End Semester Prototype  
**Scope:** Comparative log analytics across **Apache MapReduce**, **Apache Pig**, **MongoDB**, and **Apache Hive**.

A unified comparative ETL and reporting tool for large-scale semi-structured HTTP access logs. The framework guarantees **semantic equivalence** across all four execution engines by strictly maintaining identical parsing rules, cleaning contracts, batching rules, and analytical query definitions. All aggregated outputs are persisted to PostgreSQL with comprehensive execution metadata and accessible via a reporting CLI and an interactive web dashboard.

---

## 1. System Overview

```
                      +---------------------------------------+
                      | Raw NASA HTTP Logs (Jul95 + Aug95)    |
                      | 3,461,613 physical records            |
                      +-------------------+-------------------+
                                          |
                                          v
                              [ Unified Controller ]
                 CLI (`python -m etl run`) / Web UI (`python -m etl ui`)
                                          |
         +-----------------+--------------+---------------+-----------------+
         |                 |                              |                 |
         v                 v                              v                 v
   [ MapReduce ]        [ Pig ]                       [ MongoDB ]        [ Hive ]
   Two-pass offsets     LFLineLoader custom jar       Batch ingestion    External table
   Hadoop Streaming     Pig Latin scripts             $regexFind + Agg   HiveQL on Tez
         |                 |                              |                 |
         +-----------------+--------------+---------------+-----------------+
                                          |
                                          v
                              [ Contract Verification ]
                          Strict schema and equivalence check
                                          |
                                          v
                              [ Relational Database ]
                           PostgreSQL (`nosql_logs`)
                                          |
                                          v
                                [ Reporting Layer ]
                    CLI (`python -m etl report`) & Interactive UI
```

- **Unified Controller:** Dispatches jobs to any selected execution engine without changing ETL logic or query schemas.
- **Contract Verification:** Verifies row counts, column names, data types, and invariants prior to database commits.
- **Relational Storage:** PostgreSQL database (`schema/schema.sql`) records query results, run metadata, batch statistics, and stage execution timings.
- **Reporting Engine:** Terminal reporting module and a browser-based dashboard for inspecting runs and verifying cross-engine equivalence.

---

## 2. Dataset Specification & Semantics

- **Source:** Official NASA Kennedy Space Center HTTP Server Logs:
  - `NASA_access_log_Jul95.gz`
  - `NASA_access_log_Aug95.gz`
- **Volume:**
  - **July 1995:** 1,891,715 physical lines
  - **August 1995:** 1,569,898 physical lines
  - **Total Physical Lines:** 3,461,613
  - **Malformed Records:** Exactly 1 (`alyssa.p`, the unclosed final record of July 1995)
  - **Valid Parsed Records:** 3,461,612
- **Physical Line Semantics:** Lines end at `\n` only. Lone `\r` characters are preserved as data. Files are decompressed byte-for-byte and processed in strictly preserved chronological order (July then August).
- **Extracted Structured Fields:**
  - `host`, `timestamp`, `log_date`, `log_hour`, `http_method`, `resource_path`, `protocol_version`, `status_code`, `bytes_transferred` (missing `-` mapped to `0`).

---

## 3. Mandatory Analytical Queries

All four engines implement the exact query semantics specified by the course requirements:

### Query 1: Daily Traffic Summary
Computes daily traffic volume and request counts by response status.
- **Output Columns:** `log_date`, `status_code`, `request_count`, `total_bytes`
- **Full Dataset Cardinality:** 295 rows

### Query 2: Top 20 Requested Resources
Identifies the top 20 requested paths with global distinct host counts.
- **Output Columns:** `resource_path`, `request_count`, `total_bytes`, `distinct_host_count`
- **Ordering & Tie-Break:** `request_count DESC, resource_path ASC LIMIT 20`
- **Full Dataset Cardinality:** Exactly 20 rows

### Query 3: Hourly Error Analysis
Calculates hourly error rates (HTTP statuses 400–599) and distinct error client counts.
- **Output Columns:** `log_date`, `log_hour`, `error_request_count`, `total_request_count`, `error_rate`, `distinct_error_hosts`
- **Formula:** `error_rate = error_request_count / total_request_count` (exact IEEE floating-point fraction, unrounded in storage)
- **Full Dataset Cardinality:** 1,369 rows

---

## 4. Batching Contract & Decision D1

- **Sequential Batch Assignment:** Global 1-based line numbering continues seamlessly across input files:
  $$\text{batch\_id} = \lfloor(\text{line\_number} - 1) / \text{batch\_size}\rfloor + 1$$
- **Average Batch Size:**
  $$\text{avg\_batch\_size} = \frac{\text{total\_records\_processed}}{\text{number\_of\_non\_empty\_batches}}$$
- **Decision D1 (Global Query Semantics):**
  - Ingest and staging are partitioned into sequential batches (`batch_id`).
  - To guarantee exact, globally correct cardinality for distinct host metrics in Q2 (`distinct_host_count`) and Q3 (`distinct_error_hosts`), aggregation queries execute across the staged data as a single global operation. Merging independent per-batch distinct counts would cause substantial over-counting of clients.
  - As a result, final query result rows carry `batch_id = batch_count`, reflecting the complete processed corpus.

---

## 5. Execution Backends

| Engine | Paradigm | Key Implementation Details |
|---|---|---|
| **Apache MapReduce** | Distributed Two-Pass MapReduce | Two-pass architecture: Pass 1 calculates byte-split boundaries (`splits.tsv`); Pass 2 assigns sequential line numbers and batch IDs via Hadoop DistributedCache. Analytical queries execute via Hadoop Streaming with dedicated reducers for secondary sorting and distinct tracking. |
| **Apache Pig** | Dataflow Language (Pig Latin) | Custom Java loader (`LFLineLoader.jar`) numbers physical lines per file without split splitting. Pig Latin scripts parse records using regular expressions, project structured records, and compute groupings and aggregations. |
| **MongoDB** | Document Store & Aggregation | Batched document ingestion via `insert_many`. Complete parsing executed in MongoDB using `$regexFind` aggregation pipelines. Analytical queries computed using native aggregation stages (`$facet`, `$group`, `$project`). |
| **Apache Hive** | Distributed SQL (HiveQL on Tez) | External tables over HDFS with Record Separator `\036` to safely isolate binary request payloads. Staging via Parquet storage. Physical line numbering assigned using analytical windowing (`ROW_NUMBER()`). Queries executed via HiveQL over Tez. |

---

## 6. Quick Start & Usage

### 6.1 Installation
```bash
# Clone the repository
git clone https://github.com/sparshagra/NoSQL_proj.git
cd NoSQL_proj

# Install Python dependencies
pip install -r requirements.txt

# Run the automated unit test suite
python -m unittest discover -s tests -v
```

### 6.2 Service Setup
```bash
# Start required Docker services (Hadoop cluster, MongoDB, PostgreSQL)
docker build -t nosql-hadoop docker/hadoop
docker run -d --name nosql-hadoop -v "$PWD/data/plain:/data/plain:ro" nosql-hadoop
docker run -d --name nosql-mongo -p 27017:27017 mongo:7.0
docker run -d --name nosql-pg -p 5432:5432 -e POSTGRES_USER=etl -e POSTGRES_PASSWORD=nosqlpassword -e POSTGRES_DB=nosql_logs postgres:16

# Configure database credentials
export PG_USER=etl PG_PASSWORD=nosqlpassword

# Initialize PostgreSQL schema
python -m etl.rdbms.loader --init-schema
```

### 6.3 Data Preparation
```bash
# Download official NASA log archives and decompress byte-for-byte
python scripts/prepare_data.py --download

# Verify checksums and ensure no lone carriage-return artifacts
python scripts/prepare_data.py --verify
python scripts/check_line_endings.py
```

### 6.4 Interactive Web Dashboard
Launch the browser UI to select engines, trigger runs, inspect outputs, and compare performance:
```bash
python -m etl ui --open
# Dashboard runs on http://127.0.0.1:8000
```

### 6.5 CLI Execution & Equivalence Comparison
```bash
# Execute Hive pipeline on full dataset (batch size 100,000)
python -m etl run --pipeline hive --batch-size 100000 --dump-rows out/hive.json

# Execute Pig pipeline on full dataset
python -m etl run --pipeline pig --batch-size 100000 --dump-rows out/pig.json

# Verify bitwise semantic equivalence across engines
python -m etl compare out/hive.json out/pig.json
# Result: EQUIVALENT: counts and all result rows match.

# Display formatted execution and runtime report
python -m etl report --latest
```

---

## 7. Performance Benchmarks

Full benchmark runs across all 3,461,613 records with fixed batch sizes (100,000 and 1,000,000) on consistent hardware:

| Engine | Ingestion / Staging | Analytical Queries | Total Runtime | Equivalence |
|---|---|---|---|:---:|
| **MongoDB** | Fast batch insert (`insert_many`) | Native aggregation pipelines | **~190 s** | **EQUIVALENT** |
| **Apache Pig** | Single-pass loader (`LFLineLoader`) | Multi-job Pig Latin execution | **~380 s** | **EQUIVALENT** |
| **Apache Hive** | HDFS staging + Parquet CTAS | HiveQL execution on Tez | **~445 s** | **EQUIVALENT** |
| **MapReduce** | Two-pass split offset numbering | Chained Streaming jobs | **~620 s** | **EQUIVALENT** |

*Detailed benchmark logs and timing breakdowns are recorded in `benchmark_results.csv` and `benchmark_results_v2.csv`.*

---

## 8. Deliverables & Documentation

- **Final Comprehensive Report (PDF):** [report/NoSQL_final_report.pdf](report/NoSQL_final_report.pdf)
- **Architecture Diagrams (PDF):** [report/Architecture_Diagram.pdf](report/Architecture_Diagram.pdf)
- **Interactive Flowcharts:** [docs/pipeline_flowcharts.html](docs/pipeline_flowcharts.html)
- **Detailed Component Guides:**
  - Architecture & Design Decisions: [docs/architecture.md](docs/architecture.md)
  - Parsing & Equivalence Specification: [docs/contract.md](docs/contract.md)
  - MongoDB Implementation Details: [docs/mongo.md](docs/mongo.md)
  - Relational Schema & Storage: [docs/rdbms.md](docs/rdbms.md)
  - Web UI Documentation: [docs/ui.md](docs/ui.md)
  - Video Presentation Script: [docs/phase2_video_script.md](docs/phase2_video_script.md)
