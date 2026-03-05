# checkin/consumer.py

from openapi_server.controllers.service import cancel_checkin_wagon_id_delete, checkin_wagon_id_put
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
import json
import threading
from openapi_server.retry import retry_with_backoff
import time

import pybreaker
import logging

logger = logging.getLogger(__name__)

# pattern circuit breaker 
consumer_breaker = pybreaker.CircuitBreaker(
    fail_max=5,
    reset_timeout=60,
    name="consumer_breaker"
)

class ConsumerListener(pybreaker.CircuitBreakerListener):
    def state_change(self, cb, old_state, new_state):
        if str(new_state).lower() == "open":
            logger.error("Consumer breaker OPEN - downstream service down!")
        elif str(new_state).lower() == "closed":
            logger.info("Consumer breaker CLOSED - downstream recovered!")

consumer_breaker.add_listener(ConsumerListener())

@consumer_breaker
def handle_cancel_checkin(wagon_id):
    return cancel_checkin_wagon_id_delete(wagon_id)

@consumer_breaker
def handle_inspector_update(wagon_id, new_inspector_id):
    body = {"finalInspectorId": new_inspector_id}
    return checkin_wagon_id_put(int(wagon_id), body)

KAFKA_BROKER = "kafka:9093"
def safe_deserializer(m):
    if m is None:
        return None
    try:
        return json.loads(m.decode("utf-8"))
    except Exception as e:
        print(f"WARNING: Could not deserialize message: {e}", flush=True)
        return

def get_consumer_for_topic(topic: str, group_id: str):
    return KafkaConsumer(
        topic,
        bootstrap_servers=[KAFKA_BROKER],
        value_deserializer=safe_deserializer,
        group_id=group_id,              # pattern separation of queues via consumer groups (bulkheads)
        enable_auto_commit=True,
        auto_offset_reset="earliest"
    )

@retry_with_backoff(max_retries=10, base_delay=1, exceptions=(NoBrokersAvailable,))
def get_consumer():
    retries = 15
    for i in range(retries):
        try:
            consumer = get_consumer_for_topic("inspection_events", "cancel-checkin-group")
            print(f"Connected to Kafka at {KAFKA_BROKER} for inspection_events", flush=True)
            return consumer
        except NoBrokersAvailable:
            if i < retries - 1:
                print(f"Kafka not ready, retrying... ({i+1}/{retries})")
                time.sleep(5)
            else:
                raise Exception(f"FATAL: Could not connect to Kafka at {KAFKA_BROKER} after {retries} retries")

@retry_with_backoff(max_retries=10, base_delay=1, exceptions=(NoBrokersAvailable,))
def get_consumer_inspector():
    retries = 15
    for i in range(retries):
        try:
            consumer = get_consumer_for_topic("inspectorId_updated", "inspector-update-group")
            print(f"Connected to Kafka at {KAFKA_BROKER} for InspectorIdUpdated events", flush=True)
            return consumer
        except NoBrokersAvailable:
            if i < retries - 1:
                time.sleep(5)
            else:
                raise Exception(f"FATAL: Could not connect to Kafka at {KAFKA_BROKER}")


def listen_cancel_checkin(flask_app):
    consumer = get_consumer()
    print("Checkin service listening for CancelCheckIn events...")
    for message in consumer:
        event = message.value
        if event is None:
            continue
        if event.get("eventType") != "CancelCheckIn":
            continue
        
        wagon_id = event.get("wagonId")
        reason = event.get("reason", "No reason provided")
        print(f"Received CancelCheckIn for wagon {wagon_id}: {reason}", flush=True)

        try:
            with flask_app.app_context():
                resp, code = handle_cancel_checkin(wagon_id)
                print(f"Check-in for wagon {wagon_id} cancelled with status {code}", flush=True)
        except pybreaker.CircuitBreakerError:
                print(f"Breaker OPEN - skipping CancelCheckIn for wagon {wagon_id}", flush="True")      
        except Exception as e:
            print(f"Error cancelling check-in for wagon {wagon_id}: {e}", flush=True)


def listen_inspector_updated(flask_app):
    consumer = get_consumer_inspector()
    print("Checkin service listening for InspectorIdUpdated events...")
    
    for message in consumer:
        event = message.value
        if event is None:
            continue

        if event.get("eventType") != "InspectorIdUpdated":
            continue

        wagon_id = event.get("wagonId")
        new_inspector_id = event.get("newInspectorId")
        old_inspector_id = event.get("oldInspectorId")

        print(f"Received InspectorIdUpdated for wagon {wagon_id}: {old_inspector_id} -> {new_inspector_id}", flush=True)

        with flask_app.app_context():
            try:
                handle_inspector_update(wagon_id, new_inspector_id)
            except pybreaker.CircuitBreakerError:
                print(f"Breaker OPEN - skipping InspectorIdUpdated for wagon {wagon_id}", flush=True)
            except Exception as e:
                print(f"[listen_inspector_updated] Error calling checkin_wagon_id_put: {e}", flush=True)


def start_consumer(flask_app): # pattern bulkheads: Separating downstream calls -> consumer per topic
    threading.Thread(target=listen_cancel_checkin,args=(flask_app,), daemon=True).start()
    threading.Thread(target=listen_inspector_updated,args=(flask_app,), daemon=True).start()
    print("Consumers started, listening on both topics...",flush=True)
    while True:
        time.sleep(1)  
       
       