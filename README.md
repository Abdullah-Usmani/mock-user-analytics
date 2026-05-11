# mock-user-analytics (v1.0.0)

This repository contains a lightweight, end-to-end data pipeline that ingests raw application event logs, cleans and transforms them into meaningful user behavioral metrics, and serves the aggregated data via a RESTful API.

This project was built to demonstrate reliable data movement, schema design, and API serving across a realistic backend architecture.

## 📂 Project Structure

```text
project_root/
│── api/                # FastAPI application (main.py)
│── database/           # SQLite schema and initialization (schema.sql, init_db.py, app.db)
│── pipeline/           # Pandas ETL script (etl.py)
│── generate_data.py    # Synthetic data generator (injects anomalies for testing)
│── README.md
└── requirements.txt
```

## 🚀 Setup Instructions

**1. Clone and Install Dependencies**

Ensure you have Python 3.11+ installed.

```bash
git clone <your-repo-url>
cd <repo-folder>
python -m venv venv
source venv/bin/activate  # On Windows use `venv\Scripts\activate`
pip install -r requirements.txt
```

**2. Generate Synthetic Data**

Generate the raw event logs. This script intentionally injects duplicates, nulls, and outliers to test pipeline resilience.

```bash
python data/data_generator.py
```

**3. Initialize the Database**

Create the SQLite database and apply the schema (creates tables and indexes).

```bash
python database/init_db.py
```

**4. Run the ETL Pipeline**

Process the CSV and load the metrics into the database.

```bash
python pipeline/etl_pipeline.py
```

**5. Start the API Server**

```bash
uvicorn api.main:app --reload
```

Navigate to `http://127.0.0.1:8000/docs` to interact with the API and its responses via the auto-generated Swagger UI.

---

## 🧠 Key Design Decisions

### 1. Database Choice & Schema Design

**Database Choice (SQLite):** I chose SQLite for this pipeline because the assessment emphasizes a _lightweight_ architecture. It requires zero network configuration, is portable, and its standard library support in Python makes it the perfect candidate for a standalone ETL task.

**Schema & Justification:**
I implemented a two-table relational design (`events` and `session_metrics`).

- **Justification:** This design cleanly separates raw, immutable log data from pre-computed analytical views. The pipeline handles the heavy lifting of aggregation during the write phase, meaning the API serving layer only performs lightweight reads against the `session_metrics` table, optimizing for fast query response times.
- **Query Patterns & Indexing Strategy:**
  - **`events` table:** During the ETL transformation, the pipeline performs heavy `GROUP BY` operations on the `session_token`. To support this query pattern, I indexed the `session_token` column, shifting the grouping complexity to $O(\log N)$ and preventing full table scans. I also indexed the `timestamp` column to support future time-series queries (e.g., "trailing 30 days").
  - **`session_metrics` table:** The API frequently queries specific sessions. Making `session_token` the Primary Key ensures $O(1)$ lookups for the `/sessions/{token}` endpoint.

### 2. Transformation & Aggregation Logic

During the ETL Transformation phase, the Pandas pipeline applies the following explicit logic per session:

- **Total Events:** Count of unique `event_id`s.
- **Session Duration:** Calculated by finding the absolute difference in seconds between the `max(timestamp)` and `min(timestamp)` for a given session token.
- **Dominant Device:** Calculated using Pandas `mode()` to find the most frequently occurring device string.
- **Average Latency:** The mathematical mean of `response_time_ms`.

### 3. Pipeline Resilience & Idempotency

- **Deduplication:** Raw event streams often suffer from at-least-once delivery issues. The Pandas pipeline enforces strict deduplication on `event_id` prior to database insertion to prevent `IntegrityError` crashes.
- **Idempotency:** The pipeline is safe to re-run. During the Load phase, I utilized a `DELETE FROM` operation rather than dropping tables entirely. This clears state without destroying the carefully designed schema indexes.
- **Error Handling:** Malformed rows (missing session tokens or invalid timestamps) are logged as warnings and dropped without crashing the ingestion process. Outliers (latencies > 5000ms) are explicitly flagged via the logging module during the profiling stage.

## 🏗️ Architecture & Pipeline Flow

The pipeline follows a classic ETL (Extract, Transform, Load) pattern:

```text
[Raw CSV File]
      │
      ▼
[Pandas Extraction] ──► Handle missing files / raw ingestion
      │
      ▼
[Validation & Clean] ─► Deduplicate `event_id` ─► Drop NULL sessions/timestamps ─► Log Latency Outliers
      │
      ▼
[Transformation] ─────► Group by `session_token` ─► Compute duration, dominant device, avg latency, totals
      │
      ▼
[SQLite Load] ────────► Idempotent `DELETE FROM` ─► Batch Insert into `events` and `session_metrics`
      │
      ▼
[FastAPI Serving] ────► Serve `session_metrics` ─► Calculate Dataset Summaries (p95 latency)
```

## 🌐 API Design & Serving Layer

The API is built using **FastAPI**. I chose FastAPI because it provides high performance, out-of-the-box asynchronous support, and strictly enforces response schemas and parameter validation using Pydantic. Also used the following in support:

- **Pydantic:** Used to define and rigidly enforce the API's response schemas (`SessionMetrics`, `SummaryMetrics`). Pydantic ensures that the API returns exact, predictable JSON shapes, automatically validating data types and preventing internal database columns from accidentally leaking to the client.
- **Uvicorn:** Chosen as the ASGI (Asynchronous Server Gateway Interface) web server to run the FastAPI application. While FastAPI dictates _how_ the code behaves, Uvicorn handles the actual network connections, providing lightning-fast, production-ready asynchronous HTTP serving.

### Error Handling Strategy

- **Missing Tokens:** Point-lookup endpoints (e.g., `/sessions/{token}`) explicitly catch non-existent tokens and return a `404 Not Found` rather than a 500 internal server error.
- **Invalid Parameters:** FastAPI automatically validates query parameters. If a user passes a string instead of an integer for pagination (e.g., `?limit=abc`), or requests a limit outside the allowed range, the API intercepts it and returns a `422 Unprocessable Entity` with a clear explanation of the invalid field.

### Endpoints & Response Schemas

**1. `GET /sessions`**

- **Description:** Lists sessions with aggregated metrics. Supports pagination via `limit` (default 10, max 100) and `offset` (default 0) query parameters.
- **Response Schema (200 OK):**

```json
[
  {
    "session_token": "a1b2c3d4e5...",
    "total_events": 14,
    "session_duration_seconds": 340,
    "dominant_device": "Mobile",
    "avg_latency_ms": 145.5
  }
]
```

**2. `GET /sessions/{token}`**

- **Description:** Retrieves metrics for a specific, single session.
- **Response Schema (200 OK):** Returns a single JSON object matching the format above.
- **Error (404 Not Found):** `{"detail": "Session token not found"}`

**3. `GET /metrics/summary`**

- **Description:** Retrieves dataset-wide aggregates. Calculates the P95 latency using an efficient `ORDER BY ... LIMIT 1 OFFSET` strategy to avoid loading raw rows into application memory.
- **Response Schema (200 OK):**

```json
{
  "total_events_dataset": 15000,
  "avg_session_duration_seconds": 210.4,
  "event_type_breakdown": {
    "page_view": 8000,
    "button_click": 5000,
    "api_call": 2000
  },
  "p95_latency_ms": 680.0
}
```

## ⏱️ Production Orchestration

While this project is designed as a standalone script, deploying this pipeline reliably in a production environment would require the following orchestration architecture:

1.  **Scheduling & Execution (Apache Airflow / Prefect):**
    The `etl_pipeline.py` script would be converted into a DAG (Directed Acyclic Graph). It would be scheduled via a Cron expression to run on a cadence (e.g., hourly or daily), pulling the latest batch of raw logs generated by the backend.
2.  **Storage Integration:**
    Instead of reading local CSV files, the extraction phase would connect to cloud object storage (e.g., AWS S3, Google Cloud Storage) where raw event logs are dumped.
3.  **Dead Letter Queue (DLQ) for Malformed Data:**
    Currently, malformed rows (null tokens, unparseable timestamps) are skipped and logged. In production, these rejected rows would be written to a dedicated Dead Letter Queue (a separate table or storage bucket) so data engineers can inspect and recover missing data later.
4.  **Monitoring & Alerting:**
    The Python `logging` module outputs would be routed to an observability platform like Datadog or ELK (Elasticsearch, Logstash, Kibana). Alerts would be configured to trigger a PagerDuty notification if the pipeline fails, or if the number of dropped/malformed rows exceeds a designated threshold (e.g., >2% of the batch).
