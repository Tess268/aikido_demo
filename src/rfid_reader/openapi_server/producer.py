from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable, KafkaError
import json
import os
import time
from datetime import datetime
import pybreaker

KAFKA_BROKER = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9093')

kafka_circuit_breaker = pybreaker.CircuitBreaker(
    fail_max=5,
    reset_timeout=30,
    exclude=[KafkaError] # follow normal kafka configuration for internal retries
)

class EventProducer:
    def __init__(self):
        retries = 15
        for i in range(retries):
            try:
                self.producer = KafkaProducer(
                    bootstrap_servers=[KAFKA_BROKER],
                    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                    request_timeout_ms=3000, # wait max 3 seconds for broker to respond after request
                    max_block_ms=3000, # wait max 3 seconds for metadata of buffer space
                    retries=0
                )
                print(f"Connected to Kafka at {KAFKA_BROKER}")
                self.connected = True
                return
            except NoBrokersAvailable:
                print(f"Kafka not ready, retrying... ({i+1}/{retries})")
                self.connected = False
                time.sleep(5)

        raise Exception(f"Could not connect to Kafka at {KAFKA_BROKER}")
    
    # internal safe send
    def _send(self, topic: str, event: dict):
        future = self.producer.send(topic, event)

        future.get(timeout=3)

        self.producer.flush(timeout=3)

    @kafka_circuit_breaker
    def publish_tag_scanned(self, tag_id, reader_id, timestamp, rssi, wagon_id=None, location=None):
        event = {
            "tagId": tag_id,
            "readerId": reader_id,
            "timestamp": timestamp if isinstance(timestamp, str) else timestamp.isoformat(),
            "rssi": rssi,
            "wagonId": wagon_id,
            "location": location
        }
        self._send("rfid.tag.scanned", event)

    @kafka_circuit_breaker
    def publish_tag_entered_zone(self, tag_id, previous_zone, zone, entered_at, wagon_id=None):
        event = {
            "tagId": tag_id,
            "previousZone": previous_zone,
            "zone": zone,
            "enteredAt": entered_at if isinstance(entered_at, str) else entered_at.isoformat(),
            "wagonId": wagon_id
        }
        self._send("rfid.tag.entered_zone", event)

    @kafka_circuit_breaker
    def publish_tag_exited_zone(self, tag_id, zone, exited_at, wagon_id=None):
        event = {
            "tagId": tag_id,
            "zone": zone,
            "exitedAt": exited_at if isinstance(exited_at, str) else exited_at.isoformat(),
            "wagonId": wagon_id
        }
        self._send("rfid.tag.exited_zone", event)
    
    def is_connected(self):
        return self.connected