# inspection/consumer.py

from openapi_server.controllers.service import detect_damage
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
import json
from openapi_server.producer import publish_assign_track, publish_cancel_checkin, publish_inspection_started, publish_schedule_repair, publish_unassign_track
import time
KAFKA_BROKER = "kafka:9093"
def safe_deserializer(m):
    if m is None:
        return None
    try:
        return json.loads(m.decode("utf-8"))
    except Exception as e:
        print(f"WARNING: Could not deserialize message: {e}", flush=True)
        return
    
_track_consumer = None
_repair_consumer = None
_repair_cancelled_consumer = None
_consumer = None
_checkin_consumer = None
    
def get_consumer():
    global _consumer
    if _consumer is None:
        retries = 15
        for i in range(retries):
            try:
                _consumer = KafkaConsumer(
                    "wagon-checkedin",
                    bootstrap_servers=[KAFKA_BROKER],
                    value_deserializer=safe_deserializer,
                )
                print(f"Connected to Kafka at {KAFKA_BROKER}")
                break
            except NoBrokersAvailable:
                if i < retries - 1:
                    print(f"Kafka not ready, retrying... ({i+1}/{retries})")
                    time.sleep(5)
                else:
                    raise Exception(f"FATAL: Could not connect to Kafka at {KAFKA_BROKER} after {retries} retries")
    return _consumer

def get_checkin_consumer():
    global _checkin_consumer
    if _checkin_consumer is None:
        retries = 15
        for i in range(retries):
            try:
                _checkin_consumer = KafkaConsumer(
                    "wagon-events", 
                    bootstrap_servers=[KAFKA_BROKER],
                    value_deserializer=safe_deserializer,
                    auto_offset_reset='latest',
                    enable_auto_commit=True
                )
                print("Connected to Kafka for CheckInCancelled events")
                break
            except NoBrokersAvailable:
                if i < retries - 1:
                    time.sleep(5)
                else:
                    raise Exception("Could not connect to Kafka for CheckInCancelled events")
    return _checkin_consumer


def get_trackassignment_consumer():
    global _track_consumer
    if _track_consumer is None:
        retries = 15
        for i in range(retries):
            try:
                _track_consumer = KafkaConsumer(
                    "track_assignment", 
                    bootstrap_servers=[KAFKA_BROKER],
                    value_deserializer=safe_deserializer,
                    auto_offset_reset='latest', 
                    enable_auto_commit=True
                )
                print("Connected to Kafka for TrackAssignment events")
                break
            except NoBrokersAvailable:
                if i < retries - 1:
                    time.sleep(5)
                else:
                    raise Exception("Could not connect to Kafka for TrackAssignment events")
    return _track_consumer

def get_repairscheduled_consumer():
    global _repair_consumer
    if _repair_consumer is None:
        retries = 15
        for i in range(retries):
            try:
                _repair_consumer = KafkaConsumer(
                    "repair-scheduled", 
                    bootstrap_servers=[KAFKA_BROKER],
                    value_deserializer=safe_deserializer,
                    auto_offset_reset='earliest',
                    enable_auto_commit=True
                )
                print("Connected to Kafka for RepairScheduled events")
                break
            except NoBrokersAvailable:
                if i < retries - 1:
                    time.sleep(5)
                else:
                    raise Exception("Could not connect to Kafka for RepairScheduled events")
    return _repair_consumer


def get_repaircancelled_consumer():
    global _repair_cancelled_consumer
    if _repair_cancelled_consumer is None:
        retries = 15
        for i in range(retries):
            try:
                _repair_cancelled_consumer = KafkaConsumer(
                    "repair-cancelled", 
                    bootstrap_servers=[KAFKA_BROKER],
                    value_deserializer=safe_deserializer,
                    auto_offset_reset='earliest',
                    enable_auto_commit=True
                )
                print("Connected to Kafka for RepairCancelled events")
                break
            except NoBrokersAvailable:
                if i < retries - 1:
                    time.sleep(5)
                else:
                    raise Exception("Could not connect to Kafka for RepairCancelled events")
    return _repair_cancelled_consumer


def wait_for_trackassignment(wagon_id: int, timeout: int = 30):
    consumer = get_trackassignment_consumer()
    start_time = time.time()
    
    while time.time() - start_time < timeout:
        messages = consumer.poll(timeout_ms=1000)
        
        for topic_partition, records in messages.items():
            for message in records:
                event = message.value
                if event is None:
                    continue
                if event.get("eventType") == "AssignTrack" and str(event.get("wagonId")) == str(wagon_id):
                    print(f"Received AssignTrack confirmation for wagon {wagon_id}: track {event.get('trackId')}")
                    return event 
                if event.get("eventType") == "UnassignTrack" and str(event.get("wagonId")) == str(wagon_id):
                    print(f"Received UnassignTrack for wagon {wagon_id}, track assignment rolled back")
                    return None
    
    print(f"Timeout waiting for AssignTrack for wagon {wagon_id}")
    return None


def wait_for_repairscheduled(wagon_id: int, timeout: int = 30):
    consumer = get_repairscheduled_consumer()
    start_time = time.time()
    
    while time.time() - start_time < timeout:
        messages = consumer.poll(timeout_ms=1000)
        
        for topic_partition, records in messages.items():
            for message in records:
                event = message.value
                if event is None:
                    continue
                if event.get("eventType") == "RepairScheduled" and str(event.get("wagonId")) == str(wagon_id):
                    print(f"Received RepairScheduled confirmation for wagon {wagon_id}: repairId {event.get('repairId')}, track {event.get('trackId')}")
                    return event
    
    print(f"Timeout waiting for RepairScheduled for wagon {wagon_id}")

def wait_for_repairscheduled(wagon_id: int, timeout: int = 30):
    consumer = get_repairscheduled_consumer()
    start_time = time.time()
    
    while time.time() - start_time < timeout:
        messages = consumer.poll(timeout_ms=1000)  # Poll voor 1 seconde
        
        for topic_partition, records in messages.items():
            for message in records:
                event = message.value
                if event is None:
                    continue
                if event.get("eventType") == "RepairScheduled" and str(event.get("wagonId")) == str(wagon_id):
                    print(f"Received RepairScheduled confirmation for wagon {wagon_id}: repairId {event.get('repairId')}, track {event.get('trackId')}")
                    return event
    
    print(f"Timeout waiting for RepairScheduled for wagon {wagon_id}")
    return None


def wait_for_repaircancelled(wagon_id: int, timeout: int = 30):
    consumer = get_repaircancelled_consumer()
    start_time = time.time()
    
    while time.time() - start_time < timeout:
        messages = consumer.poll(timeout_ms=1000)
        
        for topic_partition, records in messages.items():
            for message in records:
                event = message.value
                if event is None:
                    continue
                if event.get("eventType") == "RepairCancelled" and str(event.get("wagonId")) == str(wagon_id):
                    print(f"Received RepairCancelled confirmation for wagon {wagon_id}: reason {event.get('reason')}")
                    return event
    
    print(f"Timeout waiting for RepairCancelled for wagon {wagon_id}")
    return None

def wait_for_checkin_cancelled(wagon_id: int, timeout: int = 30):
    consumer = get_checkin_consumer()
    start_time = time.time()
    
    while time.time() - start_time < timeout:
        messages = consumer.poll(timeout_ms=1000)
        
        for topic_partition, records in messages.items():
            for message in records:
                event = message.value
                if event is None:
                    continue
                if event.get("eventType") == "CheckInCancelled" and event.get("wagonId") == wagon_id:
                    print(f"Received CheckInCancelled confirmation for wagon {wagon_id}")
                    return True
    
    print(f"Timeout waiting for CheckInCancelled for wagon {wagon_id}")
    return False

def handle_compensation(wagon_id: int, reason: str, originating_event: dict, niveau):
    if niveau=="i":
        publish_cancel_checkin(wagon_id, reason=reason, originating_event=originating_event)
        cancelled = wait_for_checkin_cancelled(wagon_id)
        if not cancelled:
            print(f"CancelCheckIn for wagon {wagon_id} may have failed!")
    elif niveau=="s":
        publish_unassign_track(wagon_id)
        assignment_event = wait_for_trackassignment(wagon_id)
        if not assignment_event:
            print(f"UnAssigned track for wagon {wagon_id} may have failed!")
        publish_cancel_checkin(wagon_id, reason=reason, originating_event=originating_event)
        cancelled = wait_for_checkin_cancelled(wagon_id)
        if not cancelled:
            print(f"CancelCheckIn for wagon {wagon_id} may have failed!")



def start_consumer():
    print("Initializing all Kafka consumers...")
    get_trackassignment_consumer()
    get_repairscheduled_consumer()
    get_repaircancelled_consumer()
    get_checkin_consumer()
    print("All consumers initialized and ready!", flush=True)

    consumer = get_consumer()
    print("Inspection service listening for wagon-checkedin events...")
    for message in consumer:
        event = message.value
        if event is None:
            continue
        print(f"Received event: {event}", flush=True)
        try:
            event_type = event.get("eventType")

            if event_type == "WagonCheckedIn":
                wagon_id = event.get("wagonId")
                arrival_time = event.get("arrivalTime")
                track_location = event.get("trackLocation")

                try:         # not in saga, but can be useful for communication
                    publish_inspection_started(wagon_id, arrival_time, track_location)
                except Exception as e:
                    print(f"ERROR publishing InspectionStarted: {e}", flush=True)
                    handle_compensation(wagon_id, f"Failed to publish InspectionStarted: {e}", event, "i")
                    continue 
                track_id =None
                damage_detected, categories, severity = detect_damage(event)
                damage_type = categories[0] if categories else "Unknown"
                try:
                    publish_assign_track(wagon_id, damage_type)
                    assignment_event = wait_for_trackassignment(wagon_id)
                    if not assignment_event:
                        handle_compensation(wagon_id, "No track assignment received", event, "i")
                        continue
                    track_id = assignment_event.get("trackId")
                    estimated_wait_time = assignment_event.get("estimatedWaitTime")
                except Exception as e:
                    print(f"ERROR publishing AssignTrack: {e}", flush=True)
                    handle_compensation(wagon_id, f"Failed to publish AssignTrack: {e}", event, "i")
                    continue
                repair_id = None
                technician_id = None
                try:
                    publish_schedule_repair(
                        wagon_id=wagon_id,
                        track_id=track_id,
                        damage_type=damage_type
                    )

                    repair_event = wait_for_repairscheduled(wagon_id)
                    if not repair_event:
                        handle_compensation(wagon_id, "No RepairScheduled confirmation received", event,"s")
                        continue

                    repair_id = repair_event.get("repairId")
                    technician_id = repair_event.get("technicianId")

                    cancelled_event = wait_for_repaircancelled(wagon_id)
                    if cancelled_event:
                        handle_compensation(wagon_id, f"RepairCancelled: {cancelled_event.get('reason')}", event,"s")
                        continue
                except Exception as e:
                        print(f"ERROR publishing ScheduleRepair: {e}", flush=True)
                        handle_compensation(wagon_id, f"Failed to publish ScheduleRepair: {e}", event,"s")
                        continue
                    

                print(f"Workflow started for wagon {wagon_id}: assigned track {track_id}, repair scheduled with repair {repair_id}.", flush=True)

            else:
                print(f"Unknown eventType: {event_type}")

        except Exception as e:
            wagon_id = event.get("wagonId") if event else "unknown"
            print(f"Consumer error while processing event: {e}", flush=True)
            handle_compensation(wagon_id, f"Consumer error: {e}", event, "i")
                    