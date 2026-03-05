from openapi_server.controllers.default_controller import schedule_post, process_schedule_repair
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
import json
import threading
from openapi_server.retry import retry_with_backoff
import time

from datetime import datetime

KAFKA_BROKER = "kafka:9093"
def safe_deserializer(m):
    if m is None:
        return None
    try:
        return json.loads(m.decode("utf-8"))
    except Exception as e:
        print(f"WARNING: Could not deserialize message: {e}", flush=True)
        return

@retry_with_backoff(max_retries=10, base_delay=1, exceptions=(NoBrokersAvailable,))
def get_consumer_repair_scheduler():
    retries = 15
    for i in range(retries):
        try:
            consumer = KafkaConsumer(
                "schedule_repair", 
                bootstrap_servers=[KAFKA_BROKER],
                value_deserializer=safe_deserializer,
            )
            print(f"Connected to Kafka at {KAFKA_BROKER} for schedulrepair events", flush=True)
            return consumer
        except NoBrokersAvailable:
            if i < retries - 1:
                time.sleep(5)
            else:
                raise Exception(f"FATAL: Could not connect to Kafka at {KAFKA_BROKER}")


def listen_schedule_repair(flask_app):
    consumer = get_consumer_repair_scheduler()
    print("Repair sheduler listening for schedulerepair events...")
    
    
    for message in consumer:
        event = message.value
        if event is None:
            continue

        if event.get("eventType") != "ScheduleRepair":
            continue


        with flask_app.app_context():
            try:
                wagon_id = event.get("wagonId")
                track_id = event.get("trackId")
                damage_type = event.get("damageType")

                body = {
                    "eventType": "ScheduleRepair",
                    "wagonId": wagon_id,
                    "trackId": track_id,
                    "damageType": damage_type,
                    "timestamp": datetime.utcnow().isoformat()
                }
            
                process_schedule_repair(body)            
            except Exception as e:
                print(f"[listen_schedule_repair] Error calling schedule_post: {e}", flush=True)


def start_consumer(flask_app):
    threading.Thread(target=listen_schedule_repair,args=(flask_app,), daemon=True).start()
    print("Consumers started, listening on topic...",flush=True)
    while True:
        time.sleep(1)  