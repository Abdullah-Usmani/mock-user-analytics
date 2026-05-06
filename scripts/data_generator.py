import csv
import random
import uuid
import hashlib
import os
from datetime import datetime, timedelta, timezone
from faker import Faker

fake = Faker()

# Configuration
NUM_ROWS = 10000
NUM_SESSIONS = 2500
OUTPUT_FILE = os.path.join("../", "data", "raw_events.csv")

# Pre-generate a pool of hashed (SHA-256 protocol) session tokens
session_pool = [hashlib.sha256(fake.uuid4().encode()).hexdigest() for _ in range(NUM_SESSIONS)]

event_types = ['page_view', 'button_click', 'api_call', 'form_submit']
device_types = ['mobile', 'desktop', 'tablet']

def generate_row():
    """Generates a single valid event row."""
    # Base response time between 50ms and 800ms with a triangular randomized distribution
    response_time = int(random.triangular(50, 800, 150)) 
    
    return {
        "event_id": str(uuid.uuid4()),
        "session_token": random.choice(session_pool),
        "event_type": random.choice(event_types),
        # Generate timestamp within the last 7 days in ISO 8601 UTC format with the .isoformat() function call
        "timestamp": fake.date_time_between(start_date='-7d', end_date='now', tzinfo=timezone.utc).isoformat(),
        "device_type": random.choice(device_types),
        "response_time_ms": response_time
    }

def main():
    print(f"Generating {NUM_ROWS} rows of synthetic event data...")
    
    data = []
    for _ in range(NUM_ROWS):
        row = generate_row()
        
        chance = random.random()
        
        if chance < 0.01:
            # 1% chance to inject a null session_token
            row["session_token"] = None
        elif chance < 0.02:
            # 1% chance to inject an absurdly high response time
            row["response_time_ms"] = random.randint(10000, 20000)
            
        data.append(row)
        
        # 0.5% chance to inject a duplicate row
        if random.random() < 0.005:
            data.append(row.copy())

    # Write to CSV
    fieldnames = ["event_id", "session_token", "event_type", "timestamp", "device_type", "response_time_ms"]
    
    with open(OUTPUT_FILE, mode='w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(data)

    print(f"Success! {len(data)} rows written to {OUTPUT_FILE}.")
    print("Note: The total row count may be slightly higher than requested due to injected duplicates.")

if __name__ == "__main__":
    main()