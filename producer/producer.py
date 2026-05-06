import json
import time
import random
from kafka import KafkaProducer
from datetime import datetime

KAFKA_BOOTSTRAP = 'localhost:29092'
TOPIC = 'traffic-data'
SENSORS = ["J1", "J2", "J3", "J4"]

# Critical traffic is injected once every CRITICAL_INTERVAL messages
CRITICAL_INTERVAL = 15

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print(f"[PRODUCER] Connected to Kafka at {KAFKA_BOOTSTRAP}")
print(f"[PRODUCER] Publishing to topic '{TOPIC}' | Critical alert every ~{CRITICAL_INTERVAL} messages\n")

message_count = 0

while True:
    # Every CRITICAL_INTERVAL messages, simulate a congestion event (avg_speed < 10)
    is_critical = (message_count > 0) and (message_count % CRITICAL_INTERVAL == 0)

    if is_critical:
        avg_speed = random.randint(2, 9)       # Critical: below threshold
        vehicle_count = random.randint(35, 50)  # Heavy traffic
    else:
        avg_speed = random.randint(10, 60)      # Normal traffic
        vehicle_count = random.randint(0, 50)

    data = {
        "sensor_id": random.choice(SENSORS),
        "timestamp": datetime.now().isoformat(),
        "vehicle_count": vehicle_count,
        "avg_speed": avg_speed
    }

    producer.send(TOPIC, value=data)

    status = "CRITICAL" if is_critical else "normal "
    print(f"[{status}] sensor={data['sensor_id']}  vehicles={vehicle_count:>2}  speed={avg_speed:>2} km/h  ts={data['timestamp']}")

    message_count += 1
    time.sleep(1)
