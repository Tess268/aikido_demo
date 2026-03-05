from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable
import json
import os
import time
from datetime import datetime, timezone
from typing import Optional

# Haal de bootstrap servers op uit de omgevingsvariabele
KAFKA_BROKER = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9093')
producer = None

def get_producer():
    """
    Lazy initialization van Kafka producer met retry logic om op Kafka te wachten.
    Dit is essentieel in Docker Compose.
    """
    global producer
    if producer is None:
        retries = 15
        print(f"Attempting to connect to Kafka at {KAFKA_BROKER}...")
        for i in range(retries):
            try:
                producer = KafkaProducer(
                    bootstrap_servers=[KAFKA_BROKER],
                    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                ) 
                print(f"Successfully connected to Kafka at {KAFKA_BROKER}")
                break
            except NoBrokersAvailable:
                if i < retries - 1:
                    print(f"Kafka not ready, retrying... ({i+1}/{retries})")
                    time.sleep(5)
                else:
                    raise Exception(f"Could not connect to Kafka at {KAFKA_BROKER} after {retries} retries")
    
    return producer


def _send_event(topic: str, wagon_id: int, message: dict):
    p = get_producer()
    key = str(wagon_id).encode('utf-8')
    p.send(topic, key=key, value=message)
    p.flush()
    print(f"Sent event to {topic}: {message}",flush=True)

def send_repair_scheduled(repair_id: int, technician_id: int, wagon_id: int, track_id: int, start_time: datetime, estimated_duration: int):
    topic = 'repair-scheduled'
    message = {
        "eventType": "RepairScheduled",
        "repairId": repair_id,
        "technicianId": technician_id,
        "wagonId": wagon_id,
        "trackId": track_id,
        "startTime": start_time.isoformat() if isinstance(start_time, datetime) else start_time,
        "estimatedDuration": estimated_duration,
    }

    _send_event(topic, wagon_id, message)


def send_repair_cancelled(wagon_id: int, reason: str):
    topic = 'repair-cancelled'
    message = {
        "eventType": "RepairCancelled",
        "wagonId": wagon_id,
        "reason": reason
    }

    _send_event(topic, wagon_id, message)


