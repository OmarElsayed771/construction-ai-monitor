import json
import time
from confluent_kafka import Consumer
import psycopg2

# 1. Wait for the Database to wake up
# Docker starts containers fast, but Postgres takes a few seconds to accept connections.
print("Waiting for database to initialize...")
time.sleep(10) 

# 2. Connect to Postgres (using internal Docker name 'db')
try:
    conn = psycopg2.connect(
        host="db",
        database="postgres",
        user="postgres",
        password="postgres"
    )
    cur = conn.cursor()
    
    # Create the table if it doesn't exist
    cur.execute("""
        CREATE TABLE IF NOT EXISTS equipment_logs (
            id SERIAL PRIMARY KEY,
            equipment_id TEXT,
            state TEXT,
            activity TEXT,
            utilization_percent FLOAT,
            timestamp_str TEXT,
            recorded_at TIMESTAMPTZ DEFAULT NOW()
        )
    """)
    conn.commit()
    print("Database table ready.")
except Exception as e:
    print(f"Database connection failed: {e}")
    exit(1)

# 3. Connect to Kafka (using internal Docker name 'kafka')
c = Consumer({
    'bootstrap.servers': 'kafka:9092',
    'group.id': 'db-storage-group',
    'auto.offset.reset': 'earliest'
})
c.subscribe(['equipment_stats'])

print("Listening for messages... Press Ctrl+C to stop.")

try:
    while True:
        msg = c.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"Consumer error: {msg.error()}")
            continue

        # Parse the JSON payload from Kafka
        data = json.loads(msg.value().decode('utf-8'))
        
        # Insert into Postgres
        cur.execute("""
            INSERT INTO equipment_logs (equipment_id, state, activity, utilization_percent, timestamp_str)
            VALUES (%s, %s, %s, %s, %s)
        """, (
            data['equipment_id'], 
            data['utilization']['current_state'], 
            data['utilization']['current_activity'], 
            data['time_analytics']['utilization_percent'],
            data['timestamp']
        ))
        conn.commit()
        
        print(f"✅ Saved Record: {data['equipment_id']} | {data['utilization']['current_activity']}")

except KeyboardInterrupt:
    pass
finally:
    c.close()
    conn.close()