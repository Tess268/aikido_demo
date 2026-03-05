import os
import json
import time
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable
from typing import Dict, Any, List
import datetime
from datetime import datetime



KAFKA_BROKER = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9093')
producer = None 
API_VERSION = (3, 7, 0) 


def get_producer():

    global producer
    if producer is None:
        retries = 15 
        print(f"Attempting to connect to Kafka at {KAFKA_BROKER}...")
        for i in range(retries):
            try:
                producer = KafkaProducer(
                    bootstrap_servers=[KAFKA_BROKER],
                    value_serializer=lambda v: json.dumps(v).encode('utf-8')
                )
                print(f"Successfully connected to Kafka at {KAFKA_BROKER}")
                break
            except NoBrokersAvailable:
                if i < retries - 1:
                    print(f"Kafka not ready, retrying... ({i+1}/{retries})")
                    time.sleep(5) 
                else:
                    raise Exception(f"FATAL: Could not connect to Kafka at {KAFKA_BROKER} after {retries} retries")
            except Exception as e:
                print(f"Unexpected error during Kafka connection: {e}")
                raise

    return producer

"""def _send_event(topic: str, key: bytes, value: Dict[str, Any], event_name: str = "Event"):

    p = get_producer()
    try:
        future = p.send(topic, key=key, value=value)
        future.get(timeout=10)
        print(f"KAFKA: Successfully published {event_name} to topic '{topic}' for key {key}",flush=True)
    except Exception as e:
        print(f"KAFKA ERROR: Failed to publish {event_name} to '{topic}' for key {key}: {e}",flush=True)
"""
def _send_event(topic: str, key, value: Dict[str, Any], event_name: str = "Event"):
    p = get_producer()
    if not isinstance(key, (bytes, bytearray)):
        key = str(key).encode("utf-8")   
    
    try:
        future = p.send(topic, key=key, value=value)
        future.get(timeout=10)
        p.flush()
        print(f"KAFKA: Successfully published {event_name} to topic '{topic}' for key {key.decode('utf-8')}", flush=True)
    except Exception as e:
        print(f"KAFKA ERROR: Failed to publish {event_name} to '{topic}' for key {key.decode('utf-8')}: {e}", flush=True)


def publish_inspection_completed(report_data: Dict[str, Any]):
    TOPIC = "inspection_events"

    key = report_data.get("wagonId", "unknown")

    _send_event(
        topic=TOPIC,
        key=key,
        value=report_data,
        event_name="InspectionCompleted"
    )

    
def publish_damage_detected(wagon_id: int, damage_categories: List[str], severity_level: str):
    TOPIC = "damage_detected"               
    payload = {
        "eventType": "DamageDetected",
        "wagonId": wagon_id,
        "damageCategories": damage_categories,
        "severityLevel": severity_level,
        "timestamp": datetime.utcnow().isoformat()
    }
    key = wagon_id

    _send_event(TOPIC, key, payload, event_name="DamageDetected")

def publish_inspection_started(wagon_id: int, arrival_time: str, track_location: str = None):
    TOPIC = "inspection_events"

    payload = {
        "eventType": "InspectionStarted",
        "wagonId": wagon_id,
        "arrivalTime": arrival_time,
        "trackLocation": track_location,
        "timestamp": datetime.utcnow().isoformat()
    }

    key = wagon_id

    _send_event(
        topic=TOPIC,
        key=key,
        value=payload,
        event_name="InspectionStarted"
    )

def publish_assign_track(wagon_id: int, damage_type: str):
    TOPIC = "assign_track"

    payload = {
        "eventType": "AssignTrack",
        "wagonId": wagon_id,
        "damageType": damage_type,
        "timestamp": datetime.utcnow().isoformat()
    }

    key = wagon_id

    _send_event(
        topic=TOPIC,
        key=key,
        value=payload,
        event_name="AssignTrack"
    )


def publish_schedule_repair(wagon_id: int,
                           track_id: int,
                         damage_type: str):
    TOPIC = "schedule_repair"

    payload = {
        "eventType": "ScheduleRepair",
        "wagonId": wagon_id,
        "trackId": track_id,
        "damageType": damage_type,
        "timestamp": datetime.utcnow().isoformat()
    }

    key = wagon_id

    _send_event(
        topic=TOPIC,
        key=key,
        value=payload,
        event_name="ScheduleRepair"
    )

def publish_cancel_checkin(wagon_id: int, reason: str = None, originating_event: dict = None):
    TOPIC = "inspection_events"

    payload = {
        "eventType": "CancelCheckIn",
        "wagonId": wagon_id,
        "timestamp": datetime.utcnow().isoformat()
    }

    if reason:
        payload["reason"] = reason
    if originating_event:
        payload["originatingEvent"] = originating_event

    key = wagon_id
    _send_event(TOPIC, key, payload, event_name="CancelCheckIn")


def publish_unassign_track(wagon_id: int):
    TOPIC = "track_assignment"

    payload = {
        "eventType": "UnassignTrack",
        "wagonId": wagon_id,
    }

    key = wagon_id
    _send_event(TOPIC, key, payload, event_name="UnassignTrack")

def publish_inspector_updated(wagon_id: int, old_inspectorId: str, new_inspectorId: str):
    TOPIC= 'inspectorId_updated'
    payload = {
        "eventType": "InspectorIdUpdated",
        "wagonId": wagon_id,
        "oldInspectorId": old_inspectorId,
        "newInspectorId": new_inspectorId,
        "updateTime": datetime.utcnow().isoformat()
    }
    key = wagon_id
    _send_event(TOPIC, key, payload, event_name="InspectorIdUpdated")


