import connexion
import os
import redis
import json
import threading
import logging
from typing import Dict
from typing import Tuple
from typing import Union

from openapi_server.models.health200_response import Health200Response  # noqa: E501
from openapi_server.models.rfid_scan import RFIDScan  # noqa: E501
from openapi_server.models.reader_config import ReaderConfig  # noqa: E501
from openapi_server.models.reader_config_update import ReaderConfigUpdate  # noqa: E501
from openapi_server.models.scan_response import ScanResponse  # noqa: E501
from openapi_server.models.tag import Tag  # noqa: E501
from openapi_server import util

from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker
from openapi_server.models.db_models import TagDB, ReaderConfigDB

from openapi_server.producer import EventProducer
from pybreaker import CircuitBreakerError

from contextlib import contextmanager

# Logging
logger = logging.getLogger("rfid_reader")
logger.setLevel(logging.INFO)

# Setup database
DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://postgres:postgres@localhost:5432/rfid_reader_db"
)
engine = create_engine(DATABASE_URL)
Session = sessionmaker(bind=engine)

REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
CACHE_TTL = int(os.getenv("CACHE_TTL_SECONDS", "30"))

redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

producer = EventProducer()

# Bulkhead limits
BULKHEAD_LIST_TAGS = threading.BoundedSemaphore(value=10)     # max 10 concurrent reads
BULKHEAD_POST_SCAN = threading.BoundedSemaphore(value=5)      # max 5 concurrent writes
BULKHEAD_READER_CONFIG = threading.BoundedSemaphore(value=20) # cheap queries

@contextmanager
def bulkhead(semaphore: threading.BoundedSemaphore, timeout_sec=1.0):
    acquired = semaphore.acquire(timeout=timeout_sec)
    if not acquired:
        # Bulkhead full -> immediate fallback
        raise Exception("bulkhead_full")

    try:
        yield
    finally:
        semaphore.release()

def get_reader_config(reader_id):
    """Get reader configuration

    :param reader_id: 
    :type reader_id: str

    :rtype: Union[ReaderConfig, Tuple[ReaderConfig, int], Tuple[ReaderConfig, int, Dict[str, str]]
    """
    try:
        with bulkhead(BULKHEAD_READER_CONFIG, timeout_sec=0.2):
            session = Session()
            reader = session.query(ReaderConfigDB).filter_by(reader_id=reader_id).first()
            session.close()
            if not reader:
                return {"code": "404", "message": "Reader not found"}, 404
            return ReaderConfig.from_dict({
                "readerId": reader.reader_id,
                "zone": reader.zone,
                "description": reader.description,
                "enabled": reader.enabled,
                "rssiThreshold": reader.rssi_threshold,
            })
    except Exception as e:
        if "bulkhead_full" in str(e):
            return {"code": 503, "message": "Too many concurrent reader config read requests"}, 503
        raise

def health():
    """Health check for the service

    :rtype: Union[Health200Response, Tuple[Health200Response, int], Tuple[Health200Response, int, Dict[str, str]]
    """
    try:
        redis_client.ping()
        session = Session()
        session.execute(text("SELECT 1"))
        producer.is_connected()
        return {"status": "ok"}, 200
    except Exception as e:
        return {"status": "degraded", "error": str(e)}, 503


def list_tags(status=None, limit=50, offset=0):
    """List active/known tags (supports filtering)

    :param status: Filter by tag presence
    :type status: str
    :param limit: 
    :type limit: int
    :param offset: 
    :type offset: int

    :rtype: Union[List[Tag], Tuple[List[Tag], int], Tuple[List[Tag], int, Dict[str, str]]
    """
    try:
        with bulkhead(BULKHEAD_LIST_TAGS, timeout_sec=0.2):
            cache_key = f"tags:{status or 'all'}:{limit}:{offset}"

            cached = redis_client.get(cache_key)
            if cached:
                return [Tag.from_dict(t) for t in json.loads(cached)]
            
            # if no redis cache found: fallback to database
            session = Session()
            query = session.query(TagDB)
            if status:
                query = query.filter(TagDB.status == status)
            query = query.offset(offset).limit(limit)
            tags = query.all()

            session.close()

            tags_api = [
                {
                    "tagId": t.tag_id,
                    "wagonId": t.wagon_id,
                    "lastSeen": t.last_seen.isoformat() if t.last_seen else None,
                    "lastReader": t.last_reader,
                    "status": t.status,
                    "lastRssi": t.last_rssi,
                    "location": t.location,
                }
                for t in tags
            ]

            # write to redis
            redis_client.setex(cache_key, CACHE_TTL, json.dumps([tags_api]))

            return tags_api
        
    except Exception as e:
        if "bulkhead_full" in str(e):
            return {"code": 503, "message": "Too many concurrent list operations"}, 503
        raise

def post_scan(body):
    """Accept a single RFID scan from a reader

    :param rfid_scan: 
    :type rfid_scan: dict | bytes

    :rtype: Union[ScanResponse, Tuple[ScanResponse, int], Tuple[ScanResponse, int, Dict[str, str]]
    """
    try:
        with bulkhead(BULKHEAD_POST_SCAN, timeout_sec=0.5):
            rfid_scan = body
            if isinstance(rfid_scan, dict):
                scan = RFIDScan.from_dict(rfid_scan)
            else:
                scan = rfid_scan  # assume already RFIDScan

            tag_id = scan.tag_id
            # Idempotency
            idempotency_key = f"idemp:{tag_id}:{scan.timestamp.isoformat()}"

            first_processing = redis_client.set(idempotency_key, "1", nx=True, ex=10) # True if key doesn't already exists with TTL of 10 seconds 

            if not first_processing:
                return ScanResponse(code="200", message="Duplicate scan ignored")

            session = Session()

            tag = session.query(TagDB).get(tag_id)
            if not tag:
                tag = TagDB(tag_id=tag_id)
                session.add(tag)

            reader = session.query(ReaderConfigDB).get(scan.reader_id)
            if not reader:
                raise ValueError(f"Reader {scan.reader_id} does not exist")
            new_zone = reader.zone if reader else None
            old_zone = tag.location

            # Update postgres database
            tag.last_seen = scan.timestamp
            tag.last_reader = scan.reader_id
            tag.status = "present"
            tag.location = new_zone
            tag_rssi = tag.last_rssi

            reader_id = scan.reader_id
            timestamp = scan.timestamp
            wagon_id = tag.wagon_id

            session.commit()
            session.close()

            # Write-through cache update
            tag_redis_key = f"tag:{tag_id}"
            tag_data = {
                "tagId": tag_id,
                "lastReader": reader_id,
                "lastSeen": timestamp.isoformat(),
                "status": "present",
                "location": new_zone,
            }
            redis_client.setex(tag_redis_key, CACHE_TTL, json.dumps(tag_data))

            # Publish with circuit breaker handling
            try:
                producer.publish_tag_scanned(
                    tag_id = tag_id,
                    reader_id = reader_id,
                    timestamp = timestamp,
                    rssi = tag_rssi
                )

                # Zone transition logic
                if old_zone != new_zone:
                    if old_zone is None and new_zone is not None:
                        producer.publish_tag_entered_zone(
                            tag_id=tag_id,
                            previous_zone=None,
                            zone=new_zone,
                            entered_at=timestamp,
                            wagon_id=wagon_id
                        )

                    elif old_zone is not None and new_zone is None:
                        producer.publish_tag_exited_zone(
                            tag_id=tag_id,
                            zone=old_zone,
                            exited_at=timestamp,
                            wagon_id=wagon_id
                        )

                    elif old_zone is not None and new_zone is not None:
                        # moved between zones = exit old + enter new
                        producer.publish_tag_exited_zone(
                            tag_id=tag_id,
                            zone=old_zone,
                            exited_at=timestamp,
                            wagon_id=wagon_id
                        )
                        producer.publish_tag_entered_zone(
                            tag_id=tag_id,
                            previous_zone=old_zone,
                            zone=new_zone,
                            entered_at=timestamp,
                            wagon_id=wagon_id
                        )    

            except CircuitBreakerError:
                # If kafka is down the scan is saved in the database and in redis, but nothing gets published through Kafka, 
                # this is because the intermediary state should not necessarily be saved, so there is no queue needed, kafka fails fast
                logger.warning(f"Kafka circuit breaker is open. Skipping publishing for tag {tag_id}")
                return ScanResponse(code="503", message="Kafka unavailable")
            except Exception as e:
                logger.error(f"Kafka publish failed: {e}")
                return ScanResponse(code="503", message="Kafka error, but scan saved in database")

            return ScanResponse(code="202", message="Scan processed")

    except ValueError as ve: 
        return ScanResponse(code="400", message=str(ve))
    except Exception as e:
        if "bulkhead_full" in str(e):
            return ScanResponse(code="503", message="Too many concurrent scan writes")
        raise

def update_reader_config(reader_id, body):
    """Update reader configuration

    :param reader_id: 
    :type reader_id: str
    :param reader_config_update: 
    :type reader_config_update: dict | bytes

    :rtype: Union[None, Tuple[None, int], Tuple[None, int, Dict[str, str]]
    """
    try:
        with bulkhead(BULKHEAD_READER_CONFIG, timeout_sec=0.2):
            reader_config = body
            if isinstance(reader_config, dict):
                cfg = ReaderConfigUpdate.from_dict(reader_config)
            else:
                cfg = reader_config  # assume already ReaderConfig
            session = Session()
            reader = session.query(ReaderConfigDB).get(reader_id)
            if not reader:
                reader = ReaderConfigDB(reader_id=reader_id)
                session.add(reader)

            reader.zone = cfg.zone
            reader.description = cfg.description
            reader.enabled = cfg.enabled
            reader.rssi_threshold = cfg.rssi_threshold

            session.commit()
            session.close()

            return {"message": f"Config {reader_id} updated"}
        
    except Exception as e:
        if "bulkhead_full" in str(e):
            return {"code": 503, "message": "Too many concurrent reader config updates"}, 503
        raise
