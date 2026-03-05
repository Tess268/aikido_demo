# consumer.py
from kafka import KafkaConsumer
import json
import os
import time
from datetime import datetime, timezone
from kafka.errors import NoBrokersAvailable
from openapi_server.producer import send_notification_result
import hashlib
import random
from collections import OrderedDict
from kafka import TopicPartition
from .idempotency_store import TTLCache
from openapi_server.db_models import Subscription, db

# Brokeradres wordt via docker-compose environment gezet
KAFKA_BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9093")
processed_ids = TTLCache(maxsize=200_000, ttl_seconds=3*24*3600)

def start_consumer():
    while True:
        print("[Consumer] Thread gestart, probeer Kafka te verbinden...")
        try:
            print("[Consumer] Nieuwe poging om KafkaConsumer te maken...")
            consumer = KafkaConsumer(
                "wagon-checkedin",
                "wagon-checkedout",
                "wagon-statusupdated",
                "wagon-locationupdated",
                "wagon-tagged",
                "inspection_events",
                "track_assignment",
                "owner_added",
                "repair-scheduled",
                bootstrap_servers=[KAFKA_BROKER],
                auto_offset_reset="latest",
                enable_auto_commit=True,
                group_id="notification-service",
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            )

            print("Notification consumer gestart. Luistert naar wagon-events...")

            for message in consumer:
                event = message.value
                topic = message.topic
                key = message.key.decode("utf-8") if message.key else None

                print(f"Ontvangen event van {topic}: {event}")

                event_id = derive_stable_event_id(topic, key, event)
                if processed_ids.contains(event_id):
                    print(f"[DEDUP] Duplicate event {event_id} gedropt (topic={topic}, key={key})")
                    continue

                try:
                    if topic == "wagon-checkedin":
                        send_notification_result(
                            notification_id=event_id,
                            status="CHECKED_IN",
                        )
                    elif topic == "wagon-checkedout":
                        send_notification_result(
                            notification_id=event_id,
                            status="CHECKED_OUT",
                        )
                    elif topic == "wagon-statusupdated":
                        send_notification_result(
                            notification_id=event_id,
                            status=f"STATUS_CHANGED: {event['newStatus']}",
                        )
                    elif topic == "wagon-locationupdated":
                        send_notification_result(
                            notification_id=event_id,
                            status=f"LOCATION_CHANGED: {event['newLocation']}",
                        )
                    elif topic == "wagon-tagged":
                        send_notification_result(
                            notification_id=event_id,
                            status=f"TAGGED: {event['tag']}",
                        )
                    elif topic == "inspection_events":
                        event_type = event.get("eventType")
                        wagon_id = event.get("wagonId", "unknown")

                        if event_type == "InspectionCompleted":
                            if event.get("damageCategories"):
                                status = "INSPECTION_FAILED"
                            else:
                                status = "INSPECTION_OK"
                        elif event_type == "InspectionStarted":
                            status = "INSPECTION_STARTED"
                        elif event_type == "CancelCheckIn":
                            status = "CHECKIN_CANCELLED"
                        else:
                            status = f"UNKNOWN_EVENT: {event_type}"

                        send_notification_result(
                            notification_id=event_id,
                            status=status,
                        )
                    elif topic == "track_assignment":
                        event_type = event.get("eventType")
                        wagon_id = event.get("wagonId", "unknown")
                        if event_type == "AssignTrack":
                            status = f"TRACK_ASSIGNED: {event['trackId']} (Damage: {event['damageType']})"
                            if event.get("estimatedWaitTime"):
                                status += f" | ETA: {event['estimatedWaitTime']} min"
                        elif event_type == "UnassignTrack":
                            status = "TRACK_UNASSIGNED"
                        else:
                            status = f"UNKNOWN_EVENT: {event_type}"
                        send_notification_result(
                            notification_id=event_id,
                            status=status,
                        )
                    elif topic == "owner_added":
                        if event.get("eventType") == "OwnerAdded":
                            wagon_id = event["wagonId"]
                            subscriber = event["email"]
                            owner_name = event["owner"]

                            event_type = f"wagon-owner-{wagon_id}"
                            existing = Subscription.query.filter_by(
                                subscriber=subscriber,
                                event_type=event_type
                            ).first()

                            if not existing:
                                sub = Subscription(
                                    subscriber=subscriber,
                                    event_type=event_type,
                                    channel="email",
                                    endpoint=subscriber
                                )

                                db.session.add(sub)
                                db.session.commit()

                                print(f"[SUBS] Subscription created: {subscriber} -> {wagon_id}")
                            else:
                                print(f"[SUBS] Subscription already existed")
                    elif topic == "repair-scheduled":
                        event_type = event.get("eventType")
                        if event_type == "RepairScheduled":
                            status = (f"REPAIR_SCHEDULED: "
                                        f"repairId={event.get('repairId')}, "
                                        f"wagonId={event.get('wagonId')}, "
                                        f"wagonId={event.get('wagonId')}, "
                                        f"trackId={event.get('trackId')}, "
                                        f"technicianId={event.get('technicianId')}, "
                                        f"startTime={event.get('startTime')}, "
                                        f"duration={event.get('estimatedDuration')} min"
                            )
                            send_notification_result(notification_id=event_id, status=status)
                    processed_ids.remember(event_id)
                except Exception as e:
                    print(f"Fout bij verwerken event: {e}")
                    send_notification_result(
                        notification_id=f"notif-{event.get('wagonId','unknown')}",
                        status="ERROR",
                        error=str(e),
                    )
        except NoBrokersAvailable:
            print("Kafka nog niet klaar, opnieuw proberen in 5s...")
            time.sleep(5)
        except Exception as e:
            print(f"Onverwachte fout in consumer: {e}")
            time.sleep(5)


def _event_key(topic, key, event: dict) -> str:
    subset = {
        "topic": topic,
        "key": key,
        "event": event,  # neem volledige payload mee
    }
    return json.dumps(subset, sort_keys=True, separators=(",", ":"))

def derive_stable_event_id(topic: str, key: str, event: dict) -> str:
    if "eventId" in event and event["eventId"]:
        return str(event["eventId"])
    material = _event_key(topic, key, event)
    return hashlib.sha256(material.encode("utf-8")).hexdigest()
