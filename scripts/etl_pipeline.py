import pandas as pd
import sqlite3
import logging
import os
import sys

# Configuration
CSV_PATH = os.path.join(os.path.dirname(__file__), '..', 'data', 'raw_events.csv')
DB_PATH = os.path.join(os.path.dirname(__file__), '..', 'database', 'app.db')

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)

logger = logging.getLogger(__name__)

def get_most_used_device(series):
    """Helper function to find mode device type"""
    modes = series.mode()
    return modes.iloc[0] if not modes.empty else None

def run_pipeline():
    """Actual ETL Pipeline Function"""
    logger.info("Start of ETL pipeline")

    ##### Ingestion

    try:
        df = pd.read_csv(CSV_PATH)
        logger.info(f"Successfully loaded file (with {len(df)} rows): {CSV_PATH}")
    except FileNotFoundError:
        logger.error(f"No file exists at {CSV_PATH}")
        sys.exit(1)
    
    ##### Validation & Cleaning
    
    # Drop duplicate event_id rows
    initial_count = len(df)
    df = df.drop_duplicates(subset=['event_id'], keep='first')
    dupes_dropped = initial_count - len(df)
    if dupes_dropped > 0:
        logger.warning(f"{dupes_dropped} rows dropped due to duplicate event_id entries")

    # Drop rows missing critical fields
    current_count = len(df)
    CRITICAL_FIELDS = ['session_token', 'timestamp']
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

    ##### Transform (Aggregates)

    logger.info("Calculating session aggregates")

    # Group by session_token and calculate metrics
    metrics_df = df.groupby('session_token').agg(
        total_events=('event_id', 'count'),
        min_time=('timestamp', 'min'),
        max_time=('timestamp', 'max'),
        avg_latency_ms=('response_time_ms', 'mean'),
        most_used_device=('device_type', get_most_used_device)
    ).reset_index()

    # Calculate session duration
    metrics_df['session_duration_seconds'] = (
        metrics_df['max_time'] - metrics_df['min_time']
    ).dt.total_seconds().astype(int)

    # Keep only requested columns for DB
    metrics_df = metrics_df[['session_token', 'total_events', 'session_duration_seconds', 'most_used_device', 'avg_latency_ms']]

    ##### Loading into DB

    logger.info("Loading data into SQLite")

    # Convert timestamps back to strings (ISO format)
    df['timestamp'] = df['timestamp'].dt.strftime('%Y-%m-%dT%H:%M:%S.%fZ')

    try:
        conn = sqlite3.connect(DB_PATH)
        cursor = conn.cursor()

        # Clear existing tables to prevent duplicate data from re-runs
        cursor.execute("DELETE FROM events")
        cursor.execute("DELETE FROM session_metrics")
        conn.commit()

        # Write Raw Events
        df.to_sql('events', conn, if_exists='append', index=False)
        logger.info(f"{len(df)} cleaned event rows inserted into 'events' table")

        # Write Aggregated Session Metrics
        metrics_df.to_sql('session_metrics', conn, if_exists='append', index=False)
        logger.info(f"{len(df)} sessions inserted into 'session_metrics' table")

    except sqlite3.Error as e:
        logger.error(f"Database error occurred: {e}")
    finally:
        if conn:
            conn.close()

    logger.info("ETL pipeline run completed")

if __name__ == "__main__":
    run_pipeline()