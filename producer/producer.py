from kafka import KafkaProducer
import json
import random
import time
from datetime import datetime

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda x: json.dumps(x).encode('utf-8')
)

for i in range(5):

    reading = {
        "house_id": f"House_{i+1}",
        "voltage": random.randint(210, 240),
        "current": round(random.uniform(2, 10), 2),
        "timestamp": datetime.now().isoformat()
    }

    reading["power_kw"] = round(
        reading["voltage"] * reading["current"] / 1000, 2
    )

    producer.send("electricity_usage", value=reading)

    print("Sent:", reading)

    time.sleep(2)

producer.flush()
producer.close()
