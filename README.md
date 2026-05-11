# mock-user-analytics (v0.2.0)

This repository contains a lightweight, end-to-end data pipeline that ingests raw application event logs, cleans and transforms them into meaningful user behavioral metrics, and serves the aggregated data via a RESTful API.

This project was built to demonstrate reliable data movement, schema design, and API serving across a realistic backend architecture. Version 0.2.0 introduces a normalized Star Schema architecture, advanced temporal data generation to simulate realistic human workflows, and a service-oriented API capable of complex funnel and dimensional analysis.

## 📂 Project Structure

```text
project_root/
│── api/                # FastAPI application & Analytics Service (main.py)
│── data/               # Synthetic data generator
(data_generator.py, raw_events.csv)
│── database/           # SQLite schema and initialization (schema.sql, init_db.py, app.db)
│── pipeline/           # Pandas ETL script (etl_pipeline.py)
│── README.md
└── requirements.txt
```

## 💻 Setup Instructions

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

Generate the raw event logs. This script uses temporal clustering to simulate realistic user sessions and intentionally injects duplicates, nulls, and outliers to test pipeline resilience.

```bash
python data/data_generator.py
```

**3. Initialize the Database**

Create the SQLite database and apply the schema (creates tables and enforces Foreign Key constraints).

```bash
python database/init_db.py
```

**4. Run the ETL Pipeline**

Process the CSV, slice it into dimensions and facts, and load the metrics into the database.

```bash
python pipeline/etl_pipeline.py
```

**5. Start the API Server**

```bash
uvicorn api.main:app --reload
```

Navigate to `http://127.0.0.1:8000/docs` to interact with the API and its responses via the auto-generated Swagger UI.

---

## 📊 Synthetic Data Generation (`data_generator.py`)

To test the pipeline realistically, a custom data generator creates a wide-column CSV (`raw_events_v2.csv`). The script is designed to be flexible, allowing developers to parameterize the script to simulate scaling and data-quality scenarios.

**Configurable Parameters:**

- **Volume & Scale:** Adjustable global variables for `NUM_ROWS` (default: 15,000), `NUM_SESSIONS`, and dimensional pool sizes (`NUM_TENANTS`, `NUM_LOCATIONS`, `NUM_DEVICES`).
- **Performance Metrics:** Adjustable base distributions for `response_time_ms` (e.g., a triangular distribution averaging 150ms).
- **Temporal Windows:** The clustering interval for session events (default: 1800 seconds / 30 minutes).
- **Anomaly Rates:** Adjustable probability thresholds for injecting dirty data (e.g., 1% chance for nulls, 2% chance for outliers, 0.5% chance for exact duplicates).

**How it works:**

1. **Dimensional Pools:** It pre-generates pools of realistic Tenants, Locations, and Devices.
2. **Session Mapping:** It assigns a random subset of these dimensions to a specific `session_token`.
3. **Temporal Clustering:** Instead of random timestamps, each session is given a "base time". All subsequent events for that session occur within the parameterized 30-minute window to simulate human workflow (e.g., `form_submit` always happens after `page_view`).
4. **Anomaly Injection:** To test the ETL pipeline's resilience, the script injects the parameterized anomalies:
   - **Duplicates:** Exact row copies to test deduplication logic.
   - **Nulls:** Rows missing a `session_token` or `timestamp`.
   - **Outliers:** `response_time_ms` values artificially spiked to > 5000ms.

---

## ⚙️ Key Design Decisions

### 1. Database Choice & Schema Design

**Database Choice (SQLite):** I chose SQLite for this pipeline because the assessment emphasizes a _lightweight_ architecture and as I have previously used it. It requires zero network configuration, is portable, and its standard library support in Python makes it a good candidate for a standalone ETL task. The schema does have to enforces `PRAGMA foreign_keys = ON`, but still uses strict `VARCHAR` limits, making it ready for a migration to something else like PostgreSQL.

**Schema & Justification (Star Schema):**
To support filtering and future-proofing, I implemented a normalized Star Schema design (initially had a two-table design, refer to v0.1.0 and future work section).

- **Justification:** This structure separates descriptive text strings (Dimensions: `dim_tenants`, `dim_locations`, `dim_devices`) from quantitative measurements (Facts: `fact_events`, `fact_session_metrics`). This allows the API to perform specific aggregations (e.g., isolating conversion rates by device type) using standard SQL `JOIN`s without having to scan text columns.
- **Query Patterns & Indexing Strategy:**
  - **`fact_events` table:** During the ETL transformation, the pipeline performs heavy `GROUP BY` operations on the `session_token`. The `session_token` column is thus indexed, shifting the grouping complexity to $O(\log N)$ and preventing full table scans. The `timestamp` column is also indexed to support time-series queries.
  - **`fact_session_metrics` table:** The API frequently queries specific sessions. Making `session_token` the Primary Key ensures $O(1)$ lookups for the `/sessions/{token}` endpoint.

### 2. Transformation & Aggregation Logic

During the ETL Transformation phase, the Pandas pipeline applies explicit logic per session to populate `fact_session_metrics`:

- **Total Events:** Count of unique `event_id`s.
- **Session Duration:** Calculated by finding the difference in seconds between the `max(timestamp)` and `min(timestamp)` for a given session.
- **Dominant Dimensions:** Calculated using a custom Pandas `mode()` helper function to extract the mode `device_id` and `location_id` for a session.
- **Average Latency:** The mathematical mean of `response_time_ms`.

**Additive vs. Non-Additive Metrics:** The ETL pre-aggregates _Additive Facts_ (raw counts, sums, totals). The API computes _Non-Additive Ratios_ (Conversion Rates, Averages) while running. Calculating percentages in the API ensures they can be dynamically filtered by the user later without ruining the mathematics.

### 3. Pipeline Resilience & Idempotency

- **Deduplication:** Raw event streams often suffer from at-least-once delivery issues. The Pandas pipeline enforces strict deduplication on `event_id` prior to database insertion to prevent `IntegrityError` crashes.
- **Idempotency:** The pipeline is safe to re-run. During the Load phase, the `DELETE FROM` operation (dropping Facts before Dimensions to respect Foreign Keys) is used rather than dropping tables, clearing state without messing with the designed schema indexes.
- **Error Handling:** Malformed rows with important fields as NULL values (e.g. missing session tokens - can be defined with the CRITICAL_FIELDS list) are logged as warnings and dropped without crashing the ingestion process. Outliers (e.g. latencies > 1000ms - defined by ABNORMAL_RESPONSE_TIME) are explicitly flagged via the logging module during the profiling stage.

## 🏗️ Architecture & Pipeline Flow

The pipeline follows a traditional ETL (Extract, Transform, Load) pattern, updated for dimensional modeling:

```text
[Raw Wide CSV File]
      │
      ▼
[Pandas Extraction] ──► Handle missing files / raw ingestion
      │
      ▼
[Validation & Clean] ─► Deduplicate `event_id` ─► Drop NULL sessions/timestamps ─► Log Latency Outliers
      │
      ▼
[Dimensional Slice] ──► Extract unique dim_tenants, dim_locations, dim_devices
      │
      ▼
[Fact Aggregation] ───► Group by `session_token` ─► Compute duration, dominant dimensions, totals
      │
      ▼
[SQLite Load] ────────► Idempotent ordered `DELETE` ─► Batch Insert Dimensions ─► Batch Insert Facts
      │
      ▼
[FastAPI Serving] ────► AnalyticsService Helper ─► Resolve IDs ─► Serve JSON Ratios/Summaries
```

## 🌐 API Design & Serving Layer

The API is built using **FastAPI**, as it provides high performance, out-of-the-box asynchronous support, and strictly enforces response schemas and parameter validation using Pydantic. The following are also used in support:

- **Pydantic:** To define and enforce the API's response schemas (`SessionMetrics`, `SummaryMetrics`, etc.). Pydantic ensures that the API returns predictable JSON shapes, validating data types and preventing internal data leaks to the client.
- **Uvicorn:** Chosen as the ASGI (Asynchronous Server Gateway Interface) web server to run the FastAPI application. While FastAPI dictates how the code behaves, Uvicorn handles the actual network connections, providing quick and simple asynchronous HTTP serving.
- **Analytics Service Pattern:** Complex SQL logic (such as funnel conversions) is decoupled from the routing layer into an `AnalyticsService` class, ensuring code maintainability.

### Error Handling Strategy

- **Missing Tokens:** While the ETL pipeline drops rows missing tokens entirely, the API has to handle requests for validly formatted tokens that do not exist in the database. Point-lookup endpoints (e.g., `/sessions/{token}`) handle missing data. If a token or tenant ID does not exist in the database, the API catches the empty result and returns a standard `404 Not Found` HTTP exception rather than crashing the internal server.
- **Invalid Parameters:** Parameter validation is handled natively by FastAPI and Pydantic. For example, the pagination endpoint enforces limits (`ge=1, le=100`). If a client passes an invalid data type (e.g., `?limit=abc`) or an out-of-bounds integer, the API intercepts the request and returns a `422 Unprocessable Entity` with a validation message.

### Endpoints & Response Schemas

**1. `GET /sessions`**

- **Description:** Lists all sessions with aggregated metrics. Supports pagination via `limit` (default 10, max 100) and `offset` (default 0) query parameters.
- **Response Schema (200 OK):** `List[SessionMetrics]`

```json
[
  {
    "session_token": "a1b2c3d4e5...",
    "tenant_id": "org_123",
    "primary_location": "Malaysia",
    "total_events": 14,
    "session_duration_seconds": 340,
    "primary_device": "Mobile",
    "avg_latency_ms": 145.5
  }
]
```

**2. `GET /sessions/{token}`**

- **Description:** Retrieves metrics for a specific session by its unique token.
- **Response Schema (200 OK):** `SessionMetrics` (Returns a single JSON object matching the format above).
- **Error Schema (404 Not Found):** `{"detail": "Session not found"}`

**3. `GET /metrics/summary`**

- **Description:** Retrieves dataset-wide aggregates. Calculates the P95 latency using an efficient `ORDER BY ... LIMIT 1 OFFSET` strategy to avoid loading raw rows into application memory.
- **Response Schema (200 OK):** `SummaryMetrics`

```json
{
  "total_events_dataset": 15000,
  "avg_session_duration_seconds": 210.4,
  "most_used_device_overall": "Mobile",
  "event_type_breakdown": {
    "page_view": 8000,
    "button_click": 5000,
    "form_submit": 2000
  },
  "location_breakdown": {
    "Malaysia": 5000,
    "Saudi Arabia": 3000
  },
  "device_breakdown": {
    "Mobile": 9000,
    "Desktop": 6000
  },
  "funnel": {
    "step_1_page_view": 1200,
    "step_2_button_click": 900,
    "step_3_form_submit": 600,
    "conversion_rate_pct": 50.0,
    "avg_conversion_time_seconds": 125.5
  },
  "p95_latency_ms": 680.0
}
```

**4. `GET /tenants/{tenant_id}/metrics`**

- **Description:** Isolates behavior and funnel metrics for a specific organization tenant.
- **Response Schema (200 OK):** `TenantMetrics`

```json
{
  "tenant_id": "org_123",
  "total_sessions": 450,
  "total_events": 3200,
  "avg_session_duration_seconds": 185.2,
  "avg_latency_ms": 112.4,
  "conversion_rate_pct": 45.5,
  "avg_conversion_time_seconds": 98.0
}
```

- **Error Schema (404 Not Found):** `{"detail": "Session not found"}`

**5. `GET /analytics/funnel`**

- **Description:** Calculates distinct session drop-off and conversion speed across a 3-step workflow. Utilizes Common Table Expressions (CTEs) and First-Touch Attribution (`MIN(timestamp)`) to prevent negative conversion averages.
- **Response Schema (200 OK):** `FunnelMetrics` (Matches the `funnel` object schema found in `/metrics/summary`).

**6. `GET /analytics/devices`**

- **Description:** Endpoint that correlates specific OS and browser usage with application performance (`avg_latency_ms`).
- **Response Schema (200 OK):** `Dict[str, Dict[str, DevicePerformance]]`

```json
{
  "iOS": {
    "Safari": {
      "event_count": 4500,
      "avg_latency_ms": 105.2
    }
  }
}
```

**7. `GET /analytics/countries`**

- **Description:** Geographic distribution of event volume grouped by country and city.
- **Response Schema (200 OK):** `Dict[str, Dict[str, int]]`

```json
{
  "Malaysia": {
    "Kuala Lumpur": 2500,
    "Penang": 1200
  }
}
```

## ⏱️ Production Necessities

While this project is designed as a standalone script, deploying this pipeline reliably in a production environment would require some of the architecture below (additional details mentioned in next section):

1.  **Scheduling & Execution (Apache Airflow / Prefect):**
    The `etl_pipeline.py` script would be converted into a DAG (Directed Acyclic Graph). It would be scheduled via a Cronjob to run regularly (e.g., hourly or daily), pulling the latest batch of raw logs generated by the backend.
2.  **Storage Integration:**
    Instead of reading local CSV files, the extraction would connect to cloud object/bucket storage (e.g., AWS S3, Google Cloud Storage, Firebase, Supabase) where raw event logs are dumped.
3.  **Dead Letter Queue (DLQ) for Malformed Data:**
    Currently, malformed rows (null tokens, unparseable timestamps) are skipped and logged. In production, these rejected rows would be written to a dedicated Dead Letter Queue (a separate table or storage bucket) so they can be inspected, and have missing data be recovered later.
4.  **Monitoring & Alerting:**
    The Python `logging` module outputs would be routed to an observability platform like Datadog or ELK (Elasticsearch, Logstash, Kibana).

## Future Work, Challenges & Considerations

As part of the evaluation criteria, here is a reflection on the implementation strategy, deliberate trade-offs made due to time constraints, and how this architecture would evolve.

### 1. Time-Constrained Execution

Due to academic commitments (final exams soon; first one on 13th May 2026), this project was strictly time-boxed. I initially had a barebones two table and three endpoint design (v0.1.0), but left it out in favor of this Star-Schema design (v0.2.0) with more metrics as well, for a better demonstration. You can access the old version from the v0.1.0 release.

- _Note: The original two-table design (v0.1.0) can still be viewed in the repository's GitHub Releases to show the progression to the current architecture._

### 2. Security Considerations

While SQLite is used locally, the API relies on parameter binding (e.g., `WHERE tenant_id = ?`) rather than string formatting. This is a critical architectural habit to ensure the system is fundamentally protected against **SQL Injection (SQLi)** attacks if migrated to a network-facing database like PostgreSQL.

### 3. Data Realism

The current synthetic `data_generator.py` introduces basic anomalies (nulls, outliers). However, a production pipeline must be resilient to much messier realities. Future iterations of this ETL would require testing against:

- Unencrypted, malformed, or varying hash protocols for session tokens.
- Corrupted timestamps or varying, missing timezone (UTC) offsets.
- Localization inconsistencies (e.g., upper/lowercasing issues, US vs. UK English spelling in payload data).

### 4. Expanded Metrics

Given more time, the API's analytical capabilities would be expanded to include:

- **Cohort Analysis:** Tracking user retention over windows, for example 7-days or 30-days.
- **Engagement Ratios:** Daily Active Users (DAU) to Monthly Active Users (MAU).
- **Friction Metrics:** Bounce rates, time-on-page calculations, and rage-click detection.

### 5. Architectural Alternatives

This pipeline, from my understanding, had to utilize a classic **ETL** approach via Pandas (Extract, Transform in Python, Load into SQLite). In a modern data stack handling large-volume events, an **ELT** (Extract, Load, Transform) approach would be considered. Raw JSON payloads would be loaded directly into a data warehouse (like Snowflake or BigQuery) and transformed using SQL (via tools like dbt) to leverage distributed cloud computing.

### 6. Standardized Error Handling Schemas

While the current API returns clear 404 and 422 errors, a true production API would benefit from adopting an standardized error schema, such as **RFC 7807**. This would involve returning standardized JSON responses containing specific internal error codes, resolution links, and trace IDs to dramatically improve debugging and observability for downstream consumers.

### 7. Expanding the Tech Stack

For a true production deployment, I would implement the following stack upgrades:

- **Containerization:** Wrapping the API and ETL scripts in Docker files with a `docker-compose` orchestration script for perfectly reproducible environments.
- **Asynchronous Task Queues:** Using Celery + Redis to handle the ETL ingestion asynchronously without blocking the main thread.
- **Validation:** While Pydantic handles API validation perfectly, tools like **Marshmallow** could be evaluated for deeper, complex schema validation during the Pandas extraction phase.
- **Real-Time OLAP:** For sub-second dashboard rendering on massive datasets, migrating from a transactional DB to a real-time analytics database like Tinybird or ClickHouse.
