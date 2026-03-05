from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
import json
import os
import time
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from .models.db_models import TagDB

# Kafka and DB config
KAFKA_BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9093")
DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://postgres:postgres@rfid-reader-db:5432/rfid_reader_db"
)

TOPICS = [
    "wagon-checkedin",
    "wagon-checkedout",
    "wagon-locationupdated",
    "wagon-tagged"
]

# DB setup
engine = create_engine(DATABASE_URL)
Session = sessionmaker(bind=engine)

consumer = None

# Get consumer
def get_consumer():
    global consumer
    if consumer is None:
        retries = 15
        print(f"Connecting to Kafka at {KAFKA_BROKER}...")

        for i in range(retries):
            try:
                consumer = KafkaConsumer(
                    *TOPICS,
                    bootstrap_servers=[KAFKA_BROKER],
                    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                    group_id="rfid-reader-service",
                    auto_offset_reset="earliest",
                    enable_auto_commit=True
                )
                print("Kafka consumer connected.")
                break
            except NoBrokersAvailable:
                print(f"Kafka not ready, retrying ({i+1}/{retries})...")
                time.sleep(5)

        if consumer is None:
            raise Exception("Could not connect to Kafka.")

    return consumer


# events
def handle_wagon_checked_in(event: dict):
    wagon_id = event.get("wagonId")
    tag_id = event.get("tagId")

    if not tag_id:
        print(f"[checkedin] Missing tagId in event: {event}")
        return

    session = Session()
    tag = session.query(TagDB).filter_by(tag_id=tag_id).first()

    if not tag:
        # Create tag on first sight
        tag = TagDB(tag_id=tag_id)
        session.add(tag)

    tag.wagon_id = wagon_id
    tag.status = "present"
    tag.last_seen = event.get("arrivalTime")
    tag.location = event.get("trackLocation")

    session.commit()
    session.close()

    print(f"[RFID] Tag {tag_id} linked to wagon {wagon_id} (checked in)")


def handle_wagon_checked_out(event: dict):
    wagon_id = event.get("wagonId")

    session = Session()
    tags = session.query(TagDB).filter_by(wagon_id=wagon_id).all()

    for tag in tags:
        tag.status = "absent"
        tag.last_seen = event.get("departureTime")

    session.commit()
    session.close()

    print(f"[RFID] Tags for wagon {wagon_id} marked absent (checked out)")


def handle_wagon_tagged(event: dict):
    tag_id = event.get("tag")
    wagon_id = event.get("wagonId")

    if not tag_id:
        print(f"[tagged] No tag in event: {event}")
        return

    session = Session()

    tag = session.query(TagDB).filter_by(tag_id=tag_id).first()
    if not tag:
        tag = TagDB(tag_id=tag_id)
        session.add(tag)

    tag.wagon_id = wagon_id
    tag.status = "unknown"  # A newly tagged wagon is unknown
    tag.last_seen = event.get("updateTime")

    session.commit()
    session.close()

    print(f"[RFID] Tag {tag_id} mapped to wagon {wagon_id} (wagon-tagged)")


def handle_wagon_location_updated(event: dict):
    wagon_id = event.get("wagonId")
    new_location = event.get("newLocation")

    if not wagon_id:
        return

    session = Session()
    tags = session.query(TagDB).filter_by(wagon_id=wagon_id).all()

    for tag in tags:
        tag.location = new_location

    session.commit()
    session.close()

    print(f"[RFID] Updated location for tags of wagon {wagon_id}")


# main
def start_consumer():
    consumer = get_consumer()
    print("RFID Reader consumer started...")

    for msg in consumer:
        topic = msg.topic
        event = msg.value

        print(f"Received event on {topic}: {event}")

        try:
            if topic == "wagon-checkedin":
                handle_wagon_checked_in(event)

            elif topic == "wagon-checkedout":
                handle_wagon_checked_out(event)

            elif topic == "wagon-tagged":
                handle_wagon_tagged(event)

            elif topic == "wagon-locationupdated":
                handle_wagon_location_updated(event)

        except Exception as e:
            print(f"Error handling event on topic {topic}: {e}")
