from fastapi import FastAPI, HTTPException, Query, Depends
from pydantic import BaseModel
from typing import List, Dict, Optional
import sqlite3
import os
from contextlib import contextmanager

app = FastAPI(title="Mock User Analytics API (v0.2.0)", description="Optimized Star Schema Analytics")

DB_PATH = os.path.join(os.path.dirname(__file__), '..', 'database', 'app.db')

##### DB utils

@contextmanager
def get_db():
    """Context manager to ensure connections are always closed correctly."""
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
    finally:
        conn.close()

##### Response Schemas

class SessionMetrics(BaseModel):
    session_token: str
    tenant_id: str
    primary_location: str
    total_events: int
    session_duration_seconds: int
    primary_device: str
    avg_latency_ms: Optional[float]

class FunnelMetrics(BaseModel):
    step_1_page_view: int
    step_2_button_click: int
    step_3_form_submit: int
    conversion_rate_pct: float
    avg_conversion_time_seconds: float

class SummaryMetrics(BaseModel):
    total_events_dataset: int
    avg_session_duration_seconds: float
    primary_device_overall: str
    event_type_breakdown: Dict[str, int]
    location_breakdown: Dict[str, int]
    device_breakdown: Dict[str, int]
    funnel: FunnelMetrics
    p95_latency_ms: float

class TenantMetrics(BaseModel):
    tenant_id: str
    total_sessions: int
    total_events: int
    avg_session_duration_seconds: float
    avg_latency_ms: float
    conversion_rate_pct: float
    avg_conversion_time_seconds: float

class DevicePerformance(BaseModel):
    event_count: int
    avg_latency_ms: float

##### Analytics Service

class AnalyticsService:
    @staticmethod
    def get_funnel_stats(conn: sqlite3.Connection, tenant_id: Optional[str] = None) -> FunnelMetrics:
        """Calculates funnel metrics using first-touch attribution and anti-time-travel logic."""
        cursor = conn.cursor()
        
        # Build dynamic filter
        t_filter = "AND tenant_id = ?" if tenant_id else ""
        params = (tenant_id,) if tenant_id else ()

        # Get Distinct Counts for the Funnel
        cursor.execute(f"""
            SELECT event_type, COUNT(DISTINCT session_token) as session_count
            FROM fact_events 
            WHERE event_type IN ('page_view', 'button_click', 'form_submit') {t_filter}
            GROUP BY event_type
        """, params)
        
        counts = {row['event_type']: row['session_count'] for row in cursor.fetchall()}
        s1, s2, s3 = counts.get('page_view', 0), counts.get('button_click', 0), counts.get('form_submit', 0)

        # We find the first view and first submit to avoid 'refresh' noise.
        # We also enforce that the submit must happen after the view.
        cursor.execute(f"""
            WITH first_view AS (
                SELECT session_token, MIN(timestamp) as start_t 
                FROM fact_events 
                WHERE event_type = 'page_view' {t_filter}
                GROUP BY session_token
            ),
            first_submit AS (
                SELECT session_token, MIN(timestamp) as end_t 
                FROM fact_events 
                WHERE event_type = 'form_submit' {t_filter}
                GROUP BY session_token
            )
            SELECT AVG(strftime('%s', end_t) - strftime('%s', start_t))
            FROM first_view 
            JOIN first_submit ON first_view.session_token = first_submit.session_token
            WHERE end_t > start_t  -- Guardrail against negative time
        """, params + params if tenant_id else ())
        
        avg_time = cursor.fetchone()[0] or 0.0

        return FunnelMetrics(
            step_1_page_view=s1,
            step_2_button_click=s2,
            step_3_form_submit=s3,
            conversion_rate_pct=round((s3 / s1 * 100), 2) if s1 > 0 else 0.0,
            avg_conversion_time_seconds=round(avg_time, 2)
        )

##### Endpoints

@app.get("/sessions", response_model=List[SessionMetrics])
def get_all_sessions(limit: int = Query(10, ge=1, le=100), offset: int = Query(0, ge=0)):
    """List all sessions w/ aggregated metrics, including limit & offset support for pagination"""
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            SELECT f.session_token, f.tenant_id, l.country as primary_location, 
                   f.total_events, f.session_duration_seconds, 
                   d.device_category as primary_device, f.avg_latency_ms
            FROM fact_session_metrics f
            LEFT JOIN dim_locations l ON f.primary_location_id = l.location_id
            LEFT JOIN dim_devices d ON f.primary_device_id = d.device_id
            LIMIT ? OFFSET ?
        """, (limit, offset))
        return [dict(row) for row in cursor.fetchall()]

@app.get("/sessions/{token}", response_model=SessionMetrics)
def get_session_by_token(token: str):
    """Retrieve details for a single specific session token."""
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            SELECT f.session_token, f.tenant_id, l.country as primary_location, 
                   f.total_events, f.session_duration_seconds, 
                   d.device_category as primary_device, f.avg_latency_ms
            FROM fact_session_metrics f
            LEFT JOIN dim_locations l ON f.primary_location_id = l.location_id
            LEFT JOIN dim_devices d ON f.primary_device_id = d.device_id
            WHERE f.session_token = ?
        """, (token,))
        
        row = cursor.fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Session not found")
        return dict(row)

@app.get("/metrics/summary", response_model=SummaryMetrics)
def get_metrics_summary():
    with get_db() as conn:
        cursor = conn.cursor()
        
        # Aggregates
        cursor.execute("SELECT SUM(total_events), AVG(session_duration_seconds) FROM fact_session_metrics")
        total_events, avg_duration = cursor.fetchone()

        # Breakdowns
        cursor.execute("SELECT event_type, COUNT(*) as count FROM fact_events GROUP BY event_type")
        event_types = {row['event_type']: row['count'] for row in cursor.fetchall()}

        cursor.execute("""
            SELECT l.country, COUNT(e.event_id) as count 
            FROM fact_events e JOIN dim_locations l ON e.location_id = l.location_id 
            GROUP BY l.country
        """)
        locations = {row['country']: row['count'] for row in cursor.fetchall()}

        cursor.execute("""
            SELECT d.device_category, COUNT(e.event_id) as count 
            FROM fact_events e JOIN dim_devices d ON e.device_id = d.device_id 
            GROUP BY d.device_category
        """)
        devices = {row['device_category']: row['count'] for row in cursor.fetchall()}
        most_used = max(devices, key=devices.get) if devices else "Unknown"

        # Use Service for Funnel and P95
        funnel = AnalyticsService.get_funnel_stats(conn)
        
        cursor.execute("SELECT response_time_ms FROM fact_events WHERE response_time_ms IS NOT NULL ORDER BY response_time_ms ASC")
        all_latencies = [r[0] for r in cursor.fetchall()]
        p95 = all_latencies[int(len(all_latencies) * 0.95)] if all_latencies else 0.0

        return {
            "total_events_dataset": total_events or 0,
            "avg_session_duration_seconds": round(avg_duration or 0, 2),
            "primary_device_overall": most_used,
            "event_type_breakdown": event_types,
            "location_breakdown": locations,
            "device_breakdown": devices,
            "funnel": funnel,
            "p95_latency_ms": float(p95)
        }

@app.get("/tenants/{tenant_id}/metrics", response_model=TenantMetrics)
def get_tenant_metrics(tenant_id: str):
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            SELECT COUNT(session_token) as total_sessions, SUM(total_events) as total_events, 
                   AVG(session_duration_seconds) as avg_duration, AVG(avg_latency_ms) as avg_latency
            FROM fact_session_metrics WHERE tenant_id = ?
        """, (tenant_id,))
        row = cursor.fetchone()

        if not row or row['total_sessions'] == 0:
            raise HTTPException(status_code=404, detail="Tenant not found")

        funnel = AnalyticsService.get_funnel_stats(conn, tenant_id=tenant_id)

        return {
            "tenant_id": tenant_id,
            "total_sessions": row['total_sessions'],
            "total_events": row['total_events'] or 0,
            "avg_session_duration_seconds": round(row['avg_duration'] or 0.0, 2),
            "avg_latency_ms": round(row['avg_latency'] or 0.0, 2),
            "conversion_rate_pct": funnel.conversion_rate_pct,
            "avg_conversion_time_seconds": funnel.avg_conversion_time_seconds
        }

@app.get("/analytics/devices")
def get_device_breakdown() -> Dict[str, Dict[str, DevicePerformance]]:
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            SELECT d.os, d.browser, COUNT(e.event_id) as event_count, AVG(e.response_time_ms) as avg_latency
            FROM fact_events e JOIN dim_devices d ON e.device_id = d.device_id
            GROUP BY d.os, d.browser
        """)
        breakdown = {}
        for row in cursor.fetchall():
            os_name = row['os']
            if os_name not in breakdown: breakdown[os_name] = {}
            breakdown[os_name][row['browser']] = {
                "event_count": row['event_count'],
                "avg_latency_ms": round(row['avg_latency'], 2)
            }
        return breakdown

@app.get("/analytics/countries")
def get_country_breakdown() -> Dict[str, Dict[str, int]]:
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            SELECT l.country, l.city, COUNT(e.event_id) as count
            FROM fact_events e JOIN dim_locations l ON e.location_id = l.location_id
            GROUP BY l.country, l.city
        """)
        breakdown = {}
        for row in cursor.fetchall():
            country = row['country']
            if country not in breakdown: breakdown[country] = {}
            breakdown[country][row['city']] = row['count']
        return breakdown

@app.get("/analytics/funnel", response_model=FunnelMetrics)
def get_funnel_endpoint():
    with get_db() as conn:
        return AnalyticsService.get_funnel_stats(conn)