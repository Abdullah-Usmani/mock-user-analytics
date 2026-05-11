import sqlite3
import os

# Keep paths robust relative to the script's location
BASE_DIR = os.path.dirname(__file__)
DB_FILE = os.path.join(BASE_DIR, "app.db")
SCHEMA_FILE = os.path.join(BASE_DIR, "schema.sql")

def setup_database():
    """Init SQLite db with our star schema approach"""
    print(f"Setting up database: {DB_FILE}")

    # Connect to SQLite
    conn = sqlite3.connect(DB_FILE)
    
    # Enforce Foreign Keys in SQLite - for star schema
    conn.execute("PRAGMA foreign_keys = ON;")
    
    cursor = conn.cursor()

    # Read SQL file, remove BOM if present
    print(f"Reading schema from: {SCHEMA_FILE}")
    with open(SCHEMA_FILE, 'r', encoding='utf-8-sig') as f:
        schema_sql = f.read()

    # Execute SQL
    try:
        cursor.executescript(schema_sql)
        conn.commit()
        print("Database setup complete. Star schema tables and indexes created successfully.")
    except sqlite3.OperationalError as err:
        print(f"SQLite error executing schema: {err}")
        snippet = schema_sql[:200].replace('\n', ' ')
        print(f"Schema snippet: {snippet}")
        raise
    finally:
        conn.close()

if __name__ == "__main__":
    setup_database()