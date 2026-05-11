import pandas as pd
import sqlite3
import logging
import os
import sys

# Configuration
CSV_PATH = os.path.join(os.path.dirname(__file__), '..', 'data', 'raw_events_v2.csv')
DB_PATH = os.path.join(os.path.dirname(__file__), '..', 'database', 'app.db')

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)

logger = logging.getLogger(__name__)

def get_mode(series):
    """Helper function to find mode of a series"""
    modes = series.mode()
    return modes.iloc[0] if not modes.empty else None

def run_pipeline():
    """Actual ETL Pipeline Function"""
    logger.info("Start of ETL pipeline")

    ##### 1. Ingestion
    try:
        df = pd.read_csv(CSV_PATH)
        logger.info(f"Successfully loaded file (with {len(df)} rows): {CSV_PATH}")
    except FileNotFoundError:
        logger.error(f"No file exists at {CSV_PATH}")
        sys.exit(1)
    
    ##### 2. Validation & Cleaning
    
    # Drop duplicate event_id rows
    initial_count = len(df)
    df = df.drop_duplicates(subset=['event_id'], keep='first')
    dupes_dropped = initial_count - len(df)
    if dupes_dropped > 0:
        logger.warning(f"{dupes_dropped} rows dropped due to duplicate event_id entries")

    # Drop rows missing critical fields (Added tenant_id since it's a strict Foreign Key now)
    current_count = len(df)
    CRITICAL_FIELDS = ['session_token', 'timestamp', 'tenant_id']
    ABNORMAL_RESPONSE_TIME = 1000

    df = df.dropna(subset=CRITICAL_FIELDS)
    nulls_dropped = current_count - len(df)
    if nulls_dropped > 0:
        logger.warning(f"{nulls_dropped} rows dropped due to missing fields from critical fields: {CRITICAL_FIELDS}")
    
    # Convert timestamps to datetime objects
    df['timestamp'] = pd.to_datetime(df['timestamp'], errors='coerce')
    df = df.dropna(subset=['timestamp'])

    # Log late response rows
    late_responses = df[df['response_time_ms']>ABNORMAL_RESPONSE_TIME]
    if not late_responses.empty:
        logger.warning(f"{len(late_responses)} rows with high response time (>{ABNORMAL_RESPONSE_TIME})")

    ##### 3. Transform (Dimensional Slicing)
    
    logger.info("Slicing dimensions from wide dataframe")

    # Dim: Tenants
    dim_tenants = df[['tenant_id', 'tenant_name', 'subscription_tier']].drop_duplicates(subset=['tenant_id'])
    
    # Dim: Locations
    dim_locations = df[['location_id', 'country', 'city']].drop_duplicates(subset=['location_id'])
    
    # Dim: Devices
    dim_devices = df[['device_id', 'device_category', 'os', 'browser']].drop_duplicates(subset=['device_id'])

    ##### 4. Transform (Fact Aggregation)

    logger.info("Aggregating fact tables")

    # Fact: Events (Keep only the required normalized columns)
    fact_events = df[['event_id', 'session_token', 'tenant_id', 'location_id', 'device_id', 'event_type', 'timestamp', 'response_time_ms', 'event_payload']].copy()

    # Fact: Session Metrics (Group by session and tenant)
    metrics_df = df.groupby(['session_token', 'tenant_id']).agg(
        total_events=('event_id', 'count'),
        min_time=('timestamp', 'min'),
        max_time=('timestamp', 'max'),
        avg_latency_ms=('response_time_ms', 'mean'),
        primary_device_id=('device_id', get_mode),
        primary_location_id=('location_id', get_mode)
    ).reset_index()

    # Calculate session duration
    metrics_df['session_duration_seconds'] = (
        metrics_df['max_time'] - metrics_df['min_time']
    ).dt.total_seconds().astype(int)

    # Keep only requested columns for DB in correct schema order
    metrics_df = metrics_df[['session_token', 'tenant_id', 'primary_device_id', 'primary_location_id', 'total_events', 'session_duration_seconds', 'avg_latency_ms']]

    ##### 5. Loading into DB

    logger.info("Loading Star Schema data into SQLite")

    # Convert timestamps back to strings (ISO format) for SQLite
    fact_events['timestamp'] = fact_events['timestamp'].dt.strftime('%Y-%m-%dT%H:%M:%S.%fZ')

    try:
        conn = sqlite3.connect(DB_PATH)
        
        # Enforce Foreign Keys during the pipeline execution
        conn.execute("PRAGMA foreign_keys = ON;")
        cursor = conn.cursor()

        # Clear existing tables
        cursor.execute("DELETE FROM fact_session_metrics")
        cursor.execute("DELETE FROM fact_events")
        cursor.execute("DELETE FROM dim_devices")
        cursor.execute("DELETE FROM dim_locations")
        cursor.execute("DELETE FROM dim_tenants")
        conn.commit()

        # Write Dimensions to satisfy Foreign Key constraints
        dim_tenants.to_sql('dim_tenants', conn, if_exists='append', index=False)
        dim_locations.to_sql('dim_locations', conn, if_exists='append', index=False)
        dim_devices.to_sql('dim_devices', conn, if_exists='append', index=False)
        logger.info("Dimensions inserted successfully")

        # Write Facts after Dimensions written
        fact_events.to_sql('fact_events', conn, if_exists='append', index=False)
        metrics_df.to_sql('fact_session_metrics', conn, if_exists='append', index=False)
        logger.info("Fact tables inserted successfully")

    except sqlite3.Error as e:
        logger.error(f"Database error occurred: {e}")
    finally:
        if conn:
            conn.close()

    logger.info("Star Schema ETL pipeline run completed")

if __name__ == "__main__":
    run_pipeline()