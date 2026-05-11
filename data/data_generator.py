import csv
import random
import uuid
import hashlib
import os
import json
from datetime import datetime, timedelta, timezone
from faker import Faker

fake = Faker()

###### Configuration

NUM_ROWS = 15000
NUM_SESSIONS = 3000
NUM_TENANTS = 50
NUM_LOCATIONS = 100
NUM_DEVICES = 200

# Make sure the data directory exists
OUTPUT_FILE = os.path.join("data/", "raw_events_v2.csv") # Assumming Python file ran from root as 'data/data_generator.py' 

##### Pre-generate dimensional pools

print("Generating dimensional pools...")

tenants_pool = [{
    "tenant_id": f"org_{fake.uuid4()[:8]}",
    "tenant_name": fake.company(),
    "subscription_tier": random.choices(['Free', 'Pro', 'Enterprise'], weights=[60, 30, 10])[0]
} for _ in range(NUM_TENANTS)]

locations_pool = [{
    "location_id": f"loc_{fake.uuid4()[:8]}",
    "country": fake.country(),
    "city": fake.city()
} for _ in range(NUM_LOCATIONS)]

devices_pool = []
for _ in range(NUM_DEVICES):
    category = random.choices(['Mobile', 'Desktop'], weights=[70, 30])[0]
    if category == 'Mobile':
        os_name = random.choice(['iOS', 'Android'])
        browser = random.choice(['Safari', 'Chrome Mobile'])
    else:
        os_name = random.choice(['Windows', 'macOS'])
        browser = random.choice(['Chrome', 'Firefox', 'Safari'])
        
    devices_pool.append({
        "device_id": f"dev_{fake.uuid4()[:8]}",
        "device_category": category,
        "os": os_name,
        "browser": browser
    })

##### Map dimensions to sessions

# A single session should have consistent tenant, location, and device data.
sessions_map = {}
for _ in range(NUM_SESSIONS):
    token = hashlib.sha256(fake.uuid4().encode()).hexdigest()
    # Fix session to a random start time in the last 7 days
    base_time = fake.date_time_between(start_date='-7d', end_date='now', tzinfo=timezone.utc)
    
    sessions_map[token] = {
        "tenant": random.choice(tenants_pool),
        "location": random.choice(locations_pool),
        "device": random.choice(devices_pool),
        "base_timestamp": base_time
    }

event_types = ['page_view', 'button_click', 'api_call', 'form_submit']

def generate_payload(event_type):
    """Generates a dynamic JSON payload based on the event type."""
    payload = {}
    if event_type == 'button_click':
        payload = {"button_id": f"btn_{random.randint(1, 20)}", "color": random.choice(["red", "blue", "green"])}
    elif event_type == 'page_view':
        payload = {"path": fake.uri_path(), "referrer": fake.domain_name()}
    elif event_type == 'api_call':
        payload = {"endpoint": f"/api/v1/{fake.word()}", "status_code": random.choice([200, 201, 400, 500])}
    elif event_type == 'form_submit':
        payload = {"form_id": f"form_{random.randint(1,5)}", "fields_filled": random.randint(2, 10)}
        
    return json.dumps(payload)

def generate_row():
    """Generates a single valid event row matching the wide Star Schema format."""
    session_token = random.choice(list(sessions_map.keys()))
    session_context = sessions_map[session_token]
    event_type = random.choice(event_types)
    
    # Base response time
    response_time = int(random.triangular(50, 800, 150))

    # All events in a session occur within 0-1800 seconds (30 mins) of the base_timestamp
    random_offset = random.randint(0, 1800) 
    # If it's a form_submit, push it toward the end of the session window
    if event_type == 'form_submit':
        random_offset = random.randint(600, 1800) 
    event_timestamp = session_context["base_timestamp"] + timedelta(seconds=random_offset)
    
    return {
        "event_id": str(uuid.uuid4()),
        "session_token": session_token,
        
        # Tenant Data
        "tenant_id": session_context["tenant"]["tenant_id"],
        "tenant_name": session_context["tenant"]["tenant_name"],
        "subscription_tier": session_context["tenant"]["subscription_tier"],
        
        # Location Data
        "location_id": session_context["location"]["location_id"],
        "country": session_context["location"]["country"],
        "city": session_context["location"]["city"],
        
        # Device Data
        "device_id": session_context["device"]["device_id"],
        "device_category": session_context["device"]["device_category"],
        "os": session_context["device"]["os"],
        "browser": session_context["device"]["browser"],
        
        # Event Data
        "event_type": event_type,
        "timestamp": event_timestamp.isoformat(),
        "response_time_ms": response_time,
        "event_payload": generate_payload(event_type)
    }

def main():
    print(f"Generating {NUM_ROWS} rows of complex synthetic event data...")
    
    data = []
    for _ in range(NUM_ROWS):
        row = generate_row()
        chance = random.random()
        
        # Anomaly Injection
        if chance < 0.01:
            row["session_token"] = None # Malformed
        elif chance < 0.02:
            row["response_time_ms"] = random.randint(500, 20000) # Outlier
            
        data.append(row)
        
        # 0.5% chance to inject an exact duplicate
        if random.random() < 0.005:
            data.append(row.copy())

    # Write to CSV
    fieldnames = [
        "event_id", "session_token", 
        "tenant_id", "tenant_name", "subscription_tier", 
        "location_id", "country", "city", 
        "device_id", "device_category", "os", "browser", 
        "event_type", "timestamp", "response_time_ms", "event_payload"
    ]
    
    with open(OUTPUT_FILE, mode='w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(data)

    print(f"Success! {len(data)} rows written to {OUTPUT_FILE}.")

if __name__ == "__main__":
    main()