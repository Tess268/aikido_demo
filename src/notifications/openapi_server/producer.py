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


def _send_event(topic: str, key: str, message: dict):
    p = get_producer()
    p.send(topic, key=str(key).encode("utf-8"), value=message)
    print(f"Sent event to {topic}: {message}", flush=True)


# === Notification events ===

def send_notification_result(notification_id: str, status: str, error: Optional[str] = None):
    topic = "notification.send.result"
    message = {
        "notificationId": str(notification_id),
        "status": status,
        "error": error,
        "processedAt": datetime.now(timezone.utc).isoformat()
    }
    _send_event(topic, notification_id, message)


def send_subscription_created(subscription_id: str, subscriber: str, event_type: str,
                              channel: str, endpoint: Optional[str] = None):
    topic = "notification.subscription.created"
    message = {
        "subscriptionId": str(subscription_id),
        "subscriber": subscriber,
        "eventType": event_type,
        "channel": channel,
        "endpoint": endpoint,
        "createdAt": datetime.now(timezone.utc).isoformat()
    }
    _send_event(topic, subscription_id, message)


def send_subscription_deleted(subscription_id: str):
    topic = "notification.subscription.deleted"
    message = {
        "subscriptionId": str(subscription_id),
        "deletedAt": datetime.now(timezone.utc).isoformat()
    }
    _send_event(topic, subscription_id, message)
