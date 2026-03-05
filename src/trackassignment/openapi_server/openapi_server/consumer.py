# trackassignment/consumer.py

import json
import threading
import time
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

from openapi_server.db_models import db, Track, TrackAssignment as TrackAssignmentDB
from openapi_server.controllers.default_controller import _pick_track_for_assignment
from openapi_server.producer import publish_assign_track, publish_unassign_track

KAFKA_BROKER = "kafka:9093"
COMMAND_TOPIC = "assign_track"


def safe_deserializer(m):
    if m is None:
        return None
    try:
        return json.loads(m.decode("utf-8"))
    except Exception as e:
        print(f"[TrackAssignment][CONSUMER] WARNING: Could not deserialize message: {e}", flush=True)
        return None


def get_consumer():
    retries = 15
    for i in range(retries):
        try:
            consumer = KafkaConsumer(
                COMMAND_TOPIC,
                bootstrap_servers=[KAFKA_BROKER],
                value_deserializer=safe_deserializer,
                group_id="trackassignment",
                auto_offset_reset="earliest",
            )
            print(f"[TrackAssignment][CONSUMER] Connected to Kafka at {KAFKA_BROKER}", flush=True)
            return consumer
        except NoBrokersAvailable:
            if i < retries - 1:
                print(f"[TrackAssignment][CONSUMER] Kafka not ready, retrying... ({i+1}/{retries})", flush=True)
                time.sleep(5)
            else:
                raise Exception(
                    f"[TrackAssignment][CONSUMER] FATAL: Could not connect to Kafka at {KAFKA_BROKER} after {retries} retries"
                )


def _consumer_loop(flask_app):
    consumer = get_consumer()
    print("[TrackAssignment][CONSUMER] Listening for AssignTrack / UnassignTrack events...", flush=True)

    with flask_app.app_context():
        for message in consumer:
            event = message.value
            if not event:
                continue

            event_type = event.get("eventType")
            print(f"[TrackAssignment][CONSUMER] Received event: {event}", flush=True)

            if event_type == "AssignTrack":
                _handle_assign_track(event)
            elif event_type == "UnassignTrack":
                _handle_unassign_track(event)
            else:
                print(f"[TrackAssignment][CONSUMER] Unknown eventType {event_type}, ignoring", flush=True)


def start_consumer(flask_app):
    """
    Publieke functie: start de consumer in een background thread
    maar geeft meteen terug zodat Flask kan opstarten.
    """
    thread = threading.Thread(
        target=_consumer_loop,
        args=(flask_app,),
        daemon=True,
    )
    thread.start()
    print("[TrackAssignment][CONSUMER] Background consumer thread started", flush=True)


def _handle_assign_track(event: dict):
    wagon_id = event.get("wagonId")
    damage_type = event.get("damageType")

    if wagon_id is None or damage_type is None:
        print(f"[TrackAssignment][CONSUMER] Invalid AssignTrack event: {event}", flush=True)
        return

    existing = TrackAssignmentDB.query.filter_by(wagon_id=wagon_id).first()
    if existing:
        print(f"[TrackAssignment][CONSUMER] Wagon {wagon_id} already assigned to track {existing.track_id}", flush=True)
        return

    track = _pick_track_for_assignment(damage_type)
    if not track:
        print(f"[TrackAssignment][CONSUMER] No available track for wagon {wagon_id}", flush=True)
        return

    assignment = TrackAssignmentDB(
        wagon_id=wagon_id,
        track_id=track.track_id,
        damage_type=damage_type,
    )
    track.current_load += 1
    db.session.add(assignment)
    db.session.commit()

    publish_assign_track(
        wagon_id=assignment.wagon_id,
        track_id=assignment.track_id,
        damage_type=assignment.damage_type,
    )

    print(f"[TrackAssignment][CONSUMER] Assigned wagon {wagon_id} to track {track.track_id} via Kafka event", flush=True)


def _handle_unassign_track(event: dict):
    wagon_id = event.get("wagonId")
    if wagon_id is None:
        print(f"[TrackAssignment][CONSUMER] Invalid UnassignTrack event: {event}", flush=True)
        return

    assignment = TrackAssignmentDB.query.filter_by(wagon_id=wagon_id, status="assigned").first()
    if not assignment:
        print(f"[TrackAssignment][CONSUMER] Wagon {wagon_id} not assigned, nothing to unassign", flush=True)
        return

    track = Track.query.get(assignment.track_id)
    assignment.status = "unassigned"
    if track and track.current_load > 0:
        track.current_load -= 1

    db.session.commit()
    publish_unassign_track(
        wagon_id=assignment.wagon_id,
        track_id=assignment.track_id,
        reason="saga_compensation",
    )


    print(f"[TrackAssignment][CONSUMER] Unassigned wagon {wagon_id} via Kafka event", flush=True)
