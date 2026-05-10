import sqlite3
import os

DB_FILE = "app.db"
SCHEMA_FILE = "schema.sql"

def setup_database():
    """Init SQLite db with our schema"""
    print(f"Setting up database: {DB_FILE}")

    # Connection to SQLite
    conn = sqlite3.connect(DB_FILE)
    cursor = conn.cursor()

    # Read SQL file, remove BOM if present
    schema_path = os.path.join(os.path.dirname(__file__), SCHEMA_FILE)
    with open(schema_path, 'r', encoding='utf-8-sig') as f:
        schema_sql = f.read()
        print(f"File opened at: {schema_path}")

    # Execute SQL
    try:
        cursor.executescript(schema_sql)
        conn.commit()
    except sqlite3.OperationalError as err:
        print(f"SQLite error executing schema: {err}")
        snippet = schema_sql[:200].replace('\n', ' ')
        print(f"Schema snippet: {snippet}")
        raise
    finally:
        conn.close()

    print("Database setup complete.")

if __name__ == "__main__":
    setup_database()