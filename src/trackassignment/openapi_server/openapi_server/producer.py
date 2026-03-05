# openapi_server/producer.py

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable
import json
import os
import time
from datetime import datetime, timezone
from typing import Optional

KAFKA_BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9093")

TOPIC = "track_assignment"

_producer: Optional[KafkaProducer] = None


def get_producer() -> KafkaProducer:
    global _producer

    if _producer is None:
        retries = 15
        print(f"[TrackAssignment] Trying to connect to Kafka at {KAFKA_BROKER}...")
        for i in range(retries):
            try:
                _producer = KafkaProducer(
                    bootstrap_servers=[KAFKA_BROKER],
                    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                )
                print(f"[TrackAssignment] Connected to Kafka at {KAFKA_BROKER}")
                break
            except NoBrokersAvailable:
                print(f"[TrackAssignment] Kafka not ready, retry {i+1}/{retries}")
                time.sleep(5)
        else:
            raise RuntimeError("Could not connect to Kafka after retries.")

    return _producer


def _send_event(topic: str, key: bytes, value: dict, event_name: str):
    """Standaard manier om Kafka events te versturen."""
    try:
        producer = get_producer()
        producer.send(topic, key=key, value=value)
        producer.flush()
        print(f"[TrackAssignment] Published {event_name}: {value}")
    except Exception as e:
        print(f"[TrackAssignment] Failed to publish {event_name}: {e}")


def publish_assign_track(wagon_id: int, track_id: int, damage_type: str, estimated_wait_time=None):
    payload = {
        "eventType": "AssignTrack",
        "wagonId": wagon_id,
        "trackId": track_id,
        "damageType": damage_type,
        "estimatedWaitTime": estimated_wait_time,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }

    key = str(wagon_id).encode("utf-8")
    _send_event(TOPIC, key, payload, "AssignTrack")


def publish_unassign_track(wagon_id: int):
    payload = {
        "eventType": "UnassignTrack",
        "wagonId": wagon_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }

    key = str(wagon_id).encode("utf-8")
    _send_event(TOPIC, key, payload, "UnassignTrack")
