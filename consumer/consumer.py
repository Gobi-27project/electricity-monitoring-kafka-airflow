from kafka import KafkaConsumer
import json
import csv
import os

consumer = KafkaConsumer(
    "electricity_usage",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda x: json.loads(x.decode("utf-8")),
    consumer_timeout_ms=10000
)

file_path = "../data/raw/electricity_readings.csv"

os.makedirs("../data/raw", exist_ok=True)

with open(file_path, "w", newline="") as file:
    writer = csv.DictWriter(
        file,
        fieldnames=["house_id", "voltage", "current", "timestamp", "power_kw"]
    )

    writer.writeheader()

    for reading in consumer:
        writer.writerow(reading.value)
        print("Received:", reading.value)

consumer.close()
print("Data saved successfully!")
