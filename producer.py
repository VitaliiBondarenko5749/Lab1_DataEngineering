import csv
import json
import os
import time
from typing import Dict

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable


CSV_FILE = os.getenv("CSV_FILE", "/data/Divvy_Trips_2019_Q4.csv")
BOOTSTRAP_SERVERS = os.getenv("BOOTSTRAP_SERVERS", "broker1:9092,broker2:9093")
TOPICS = [topic.strip() for topic in os.getenv("TOPICS", "Topic1,Topic2").split(",") if topic.strip()]
SEND_DELAY_SECONDS = float(os.getenv("SEND_DELAY_SECONDS", "0.0"))
MAX_MESSAGES = int(os.getenv("MAX_MESSAGES", "100"))


def create_producer() -> KafkaProducer:
    retries = 30
    for attempt in range(1, retries + 1):
        try:
            return KafkaProducer(
                bootstrap_servers=[server.strip() for server in BOOTSTRAP_SERVERS.split(",")],
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda v: str(v).encode("utf-8"),
                acks="all",
                retries=5,
            )
        except NoBrokersAvailable:
            if attempt == retries:
                raise
            print(f"[producer] Kafka is not ready (attempt {attempt}/{retries}), retrying in 2s...")
            time.sleep(2)
    raise RuntimeError("Could not connect to Kafka brokers.")


def row_to_event(row: Dict[str, str]) -> Dict[str, str]:
    return {
        "event_type": "trip_record",
        "trip_id": row.get("trip_id"),
        "start_time": row.get("start_time"),
        "end_time": row.get("end_time"),
        "bike_id": row.get("bikeid"),
        "tripduration": row.get("tripduration"),
        "from_station_id": row.get("from_station_id"),
        "from_station_name": row.get("from_station_name"),
        "to_station_id": row.get("to_station_id"),
        "to_station_name": row.get("to_station_name"),
        "usertype": row.get("usertype"),
        "gender": row.get("gender"),
        "birthyear": row.get("birthyear"),
    }


def main() -> None:
    if not os.path.exists(CSV_FILE):
        raise FileNotFoundError(f"CSV file not found: {CSV_FILE}")

    producer = create_producer()
    sent_count = 0

    print(f"[producer] Reading CSV: {CSV_FILE}")
    print(f"[producer] Sending messages to topics: {TOPICS}")

    with open(CSV_FILE, "r", encoding="utf-8", newline="") as csv_file:
        reader = csv.DictReader(csv_file)
        for row in reader:
            event = row_to_event(row)
            key = event.get("trip_id", "unknown")

            for topic in TOPICS:
                producer.send(topic, key=key, value=event)

            sent_count += 1
            if sent_count % 100 == 0:
                print(f"[producer] Published {sent_count} CSV records to all topics.")

            if SEND_DELAY_SECONDS > 0:
                time.sleep(SEND_DELAY_SECONDS)

            if MAX_MESSAGES > 0 and sent_count >= MAX_MESSAGES:
                break

    producer.flush()
    producer.close()
    print(f"[producer] Finished. Sent {sent_count} CSV records to each topic.")


if __name__ == "__main__":
    main()
