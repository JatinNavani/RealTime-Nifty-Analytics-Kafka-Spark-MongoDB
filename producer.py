from kafka import KafkaProducer
import json
import random
import time
from datetime import datetime

# -----------------------------
# CONFIGURATION
# -----------------------------
KAFKA_BROKER = 'localhost:9092'
TOPIC_NAME = 'nifty_stream'

# Initialize Kafka Producer
producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BROKER],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Base price for simulation
base_price = 22500.0  # example current NIFTY 50 level

print(f"[INFO] Streaming live price ticks to topic '{TOPIC_NAME}'...\nPress Ctrl+C to stop.\n")

try:
    while True:
        # Simulate random price movement
        change = random.uniform(-0.15, 0.15)
        base_price = round(base_price * (1 + change / 100), 2)

        data = {
            "symbol": "NIFTY50",
            "price": base_price,
            "change_percent": round(change, 3),
            "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        }

        # Send to Kafka
        producer.send(TOPIC_NAME, value=data)
        producer.flush()

        print(f"[SENT] {data}")
        time.sleep(1)  # 1-second interval

except KeyboardInterrupt:
    print("\n[STOPPED] Streaming stopped by user.")
finally:
    producer.close()
