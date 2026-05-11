from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel
from typing import List, Dict, Optional
import sqlite3
import os

app = FastAPI(title="Mock User Analytics API", description="Mock API to query session metrics")

DB_PATH = os.path.join(os.path.dirname(__file__), '..', 'database', 'app.db')

def get_db_connection():
    """Yields database connection and return dictionaries"""
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn

##### Response Schemas

class SessionMetrics(BaseModel):
    session_token: str
    total_events: int
    session_duration_seconds: int
    most_used_device: Optional[str]
    avg_latency_ms: Optional[float]

class SummaryMetrics(BaseModel):
    total_events_dataset: int
    avg_session_duration_seconds: float
    event_type_breakdown: Dict[str, int]
    p95_latency_ms: float


##### Endpoints

@app.get("/sessions", response_model=List[SessionMetrics])
def get_all_sessions(limit: int = Query(10, ge=1, le=100), offset: int = Query(0, ge=0)):
    """List all sessions w/ aggregated metrics, including limit & offset support for pagination"""
    conn = get_db_connection()
    cursor = conn.cursor()

    cursor.execute("""
        SELECT session_token, total_events, session_duration_seconds, most_used_device, avg_latency_ms
        FROM session_metrics
        LIMIT ? OFFSET ?
    """, (limit, offset))

    rows = cursor.fetchall()
    conn.close()

    return [dict(row) for row in rows]

@app.get("/sessions/{token}", response_model=SessionMetrics)
def get_session_by_token(token: str):
    """Get metrics for a specific session by its token id"""
    conn = get_db_connection()
    cursor = conn.cursor()

    cursor.execute("""
        SELECT session_token, total_events, session_duration_seconds, most_used_device, avg_latency_ms
        FROM session_metrics
        WHERE session_token = ?
    """, (token,))
    
    row = cursor.fetchone()
    conn.close()

    if not row:
        raise HTTPException(status_code=404, detail=f"Session with token {token} not found")
    
    return dict(row)

@app.get("/metrics/summary", response_model=SummaryMetrics)
def get_metrics_summary():
    """Get dataset-wide aggregates"""
    conn = get_db_connection()
    cursor = conn.cursor()
    
    # Total events
    cursor.execute("SELECT SUM(total_events) FROM session_metrics")
    total_events = cursor.fetchone()[0] or 0

    # Average session duration
    cursor.execute("SELECT AVG(session_duration_seconds) FROM session_metrics")
    avg_duration = cursor.fetchone()[0] or 0.0

    # Event type breakdown
    cursor.execute("SELECT event_type, COUNT(*) as count FROM events GROUP BY event_type")
    breakdown_rows = cursor.fetchall()
    event_type_breakdown = {row['event_type']: row['count'] for row in breakdown_rows}

    # P95 latency calculation, since SQLite doesn't have PERCENTILE_CONT()
    cursor.execute("SELECT COUNT(*) FROM events WHERE response_time_ms IS NOT NULL")
    total_latency_rows = cursor.fetchone()[0]
    p95_latency = 0.0
    if total_latency_rows > 0:
        offset_idx = int(total_latency_rows * 0.95)
        cursor.execute("""
            SELECT response_time_ms FROM events
            WHERE response_time_ms IS NOT NULL
            ORDER BY response_time_ms ASC
            LIMIT 1 OFFSET ?
            """, (offset_idx,))
        result = cursor.fetchone()
        if result:
            p95_latency = result[0]

    conn.close()

    return {
        "total_events_dataset": total_events,
        "avg_session_duration_seconds": round(avg_duration, 2),
        "event_type_breakdown": event_type_breakdown,
        "p95_latency_ms": float(p95_latency)
    }