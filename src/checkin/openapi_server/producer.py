from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable
import json
import os
import time
import pybreaker 
import logging
from datetime import datetime, timezone
from typing import Optional
from openapi_server.retry import retry_with_backoff

logger = logging.getLogger(__name__) 

kafka_circuit_breaker = pybreaker.CircuitBreaker( # pattern circuit breakers
    fail_max=5,           
    reset_timeout=60,           
    name='kafka_producer'
)

def on_circuit_open(breaker, last_exc):
    logger.error(f"Kafka Circuit Breaker OPEN - Kafka is down! Last error: {last_exc}")

def on_circuit_close(breaker):
    logger.info(f"Kafka Circuit Breaker CLOSED - Kafka recovered!")

class MyListener(pybreaker.CircuitBreakerListener):
    def state_change(self, cb, old, new):
        if str(new).lower() == "open":
            logger.error(f"Kafka Circuit Breaker OPEN - Kafka is down!")
        elif str(new).lower() == "closed":
            logger.info(f"Kafka Circuit Breaker CLOSED - Kafka recovered!")

kafka_circuit_breaker.add_listener(MyListener())

KAFKA_BROKER = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9093')

_producers = {}  # pattern caching per topic

def get_producer_for_topic(topic: str): # pattern bulkheads: Separating downstream calls -> producer per topic 
    if topic not in _producers:
        retries = 15
        print(f"Attempting to connect to Kafka at {KAFKA_BROKER} for topic {topic}...")
        for i in range(retries):
            try:
                _producers[topic] = KafkaProducer(
                    bootstrap_servers=[KAFKA_BROKER],
                    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                    request_timeout_ms=5000, # pattern timeout (max 5s for broker)
                    max_in_flight_requests_per_connection=5  # limiter
                )
                print(f"Successfully connected to Kafka at {KAFKA_BROKER} for topic {topic}")
                break
            except NoBrokersAvailable:
                if i < retries - 1:
                    print(f"Kafka not ready for {topic}, retrying... ({i+1}/{retries})")
                    time.sleep(5)
                else:
                    raise Exception(f"Could not connect to Kafka at {KAFKA_BROKER} after {retries} retries")
    return _producers[topic]


@kafka_circuit_breaker
def send_with_breaker(producer, topic, key, message):
    return producer.send(topic, key=key, value=message)

@retry_with_backoff(max_retries=10, base_delay=1, exceptions=(Exception,))
def _send_event(topic: str, wagon_id: int, message: dict):
    try:
       
        p = get_producer_for_topic(topic)
        key = str(wagon_id).encode('utf-8')
        future = send_with_breaker(p, topic, key, message)
        p.flush()
        print(f"Sent event to {topic}: {message}", flush=True)


    except pybreaker.CircuitBreakerError:
        logger.warning(f"Circuit OPEN - Skipping Kafka event for wagon {wagon_id} on topic {topic}")
        
    except Exception as e:
        logger.error(f"Kafka error for wagon {wagon_id}: {e}")
        raise


def send_wagon_checked_in(wagon_id: int, arrival_time: datetime, track_location: str):
    topic = 'wagon-checkedin'
    message = {
        "eventType": "WagonCheckedIn",
        "wagonId": wagon_id,
        "arrivalTime": arrival_time.isoformat() if isinstance(arrival_time, datetime) else arrival_time,
        "trackLocation": track_location
    }
    _send_event(topic, wagon_id, message)


def send_wagon_checked_out(wagon_id: int, departure_time: datetime):
    topic = 'wagon-checkedout'
    message = {
        "eventType": "WagonCheckedOut",
        "wagonId": wagon_id,
        "departureTime": departure_time.isoformat() if isinstance(departure_time, datetime) else departure_time
    }
    _send_event(topic, wagon_id, message)


def send_wagon_status_updated(wagon_id: int, old_status: str, new_status: str, update_time: Optional[datetime] = None):
    topic = 'wagon-statusupdated'
    message = {
        "eventType": "WagonStatusUpdated",
        "wagonId": wagon_id,
        "oldStatus": old_status,
        "newStatus": new_status,
        "updateTime": (update_time or datetime.now(timezone.utc)).isoformat()
    }
    _send_event(topic, wagon_id, message)


def send_wagon_location_updated(wagon_id: int, old_location: str, new_location: str, update_time: Optional[datetime] = None):
    topic = 'wagon-locationupdated'
    message = {
        "eventType": "WagonLocationUpdated",
        "wagonId": wagon_id,
        "oldLocation": old_location,
        "newLocation": new_location,
        "updateTime": (update_time or datetime.now(timezone.utc)).isoformat()
    }
    _send_event(topic, wagon_id, message)



def send_wagon_tagged(wagon_id: int, tag: str, update_time: Optional[datetime] = None):
    topic = 'wagon-tagged'
    message = {
        "eventType": "WagonTagged",
        "wagonId": wagon_id,
        "tag": tag,
        "updateTime": (update_time or datetime.now(timezone.utc)).isoformat()
    }
    _send_event(topic, wagon_id, message)

def send_checkin_cancelled_event(wagon_id: int, reason: str):
    topic = "wagon-cancelled"
    message = {
        "eventType": "CheckInCancelled",
        "wagonId": wagon_id,
        "reason": reason,
        "timestamp": datetime.now(timezone.utc).isoformat()
    }
    _send_event(topic, wagon_id, message)

def send_owner_for_notif(wagon_id: int, owner:str, email:str):
    topic = "owner_added"

    message = {
        "eventType": "OwnerAdded",
        "wagonId": wagon_id,
        "owner" : owner,
        "email" : email
    }
    _send_event(topic, wagon_id,message)
