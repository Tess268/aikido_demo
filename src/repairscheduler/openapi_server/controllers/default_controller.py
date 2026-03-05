import connexion
from typing import Dict
from typing import Tuple
from typing import Union

from openapi_server.models.repair_schedule import RepairSchedule  # noqa: E501
from openapi_server import util
from openapi_server.db_models import db, Repair, Technician
from openapi_server.producer import send_repair_scheduled, send_repair_cancelled
from flask import jsonify

from datetime import datetime

DAMAGE_DURATION_ESTIMATE = {
    "FrameDamage": 240,        # 4 hours
    "ChassisCrack": 360,       # 6 hours
    "SideWallDent": 90,        # 1.5 hours
    "RoofDamage": 180,         # 3 hours
    "WheelFlatSpot": 120,      # 2 hours
    "WheelCrack": 300,         # 5 hours
    "BrakeShoeWorn": 60,       # 1 hour
    "BrakeSystemLeak": 150,    # 2.5 hours
    "AirHoseLeak": 45,         # 45 minutes
    "CouplerDamage": 200,      # 3h20
    "BufferWear": 75,          # 1h15
    "RustCorrosion": 180,      # 3 hours
    "SensorFault": 90,         # 1.5 hours
    "CableDamage": 120,        # 2 hours
    "DoorMisalignment": 80,    # ~1 hour 20
    "PanelCracks": 110         # ~1 hour 50
}

def _add_mock_technicians():
    t1 = Technician(name="Smith", firstname="John", available=True)
    t2 = Technician(name="Doe", firstname="Jane", available=False)
    t3 = Technician(name="Garcia", firstname="Maria", available=True)

    db.session.add_all([t1, t2, t3])
    db.session.flush()  # assign IDs before using them in Repairs

def _get_available_technician():
    technician = Technician.query.first()

    if not technician:
        _add_mock_technicians()
    

    technician = Technician.query.filter_by(available=True)

    if not technician:
        return None
    
    return technician.first()

def process_schedule_repair(data: dict) -> int:
    """
    Business logic for ScheduleRepair.

    :param data: dict with keys wagonId, trackId, damageType, timestamp, ...
    :return: HTTP-ish status code (200 on success, 500 on failure)
    """

    wagon_id = data.get("wagonId")
    track_id = data.get("trackId")
    damage_type = data.get("damageType")
    timestamp_str = data.get("timestamp")

    # Basic validation (you can make this stricter if needed)
    if wagon_id is None or track_id is None or damage_type is None or timestamp_str is None:
        print("[process_schedule_repair] Missing required fields in data:", data, flush=True)
        return 400

    technician = _get_available_technician()

    if not technician:
        try:
            # repair.wagon_id didn't exist here before, that was a bug.
            # Use the wagon_id from the data instead.
            send_repair_cancelled(int(wagon_id), "No available technician")
        except Exception as e:
            print(f"WARNING: Could not publish Kafka event (cancelled): {e}", flush=True)
        return 500

    # Parse timestamp
    try:
        start_time = datetime.fromisoformat(timestamp_str)
    except Exception as e:
        print(f"[process_schedule_repair] Invalid timestamp '{timestamp_str}': {e}", flush=True)
        return 400

    estimated_duration = DAMAGE_DURATION_ESTIMATE.get(damage_type)
    if estimated_duration is None:
        print(f"[process_schedule_repair] Unknown damageType '{damage_type}'", flush=True)
        return 400

    repair = Repair(
        wagon_id=int(wagon_id),
        track_id=int(track_id),
        technician_id=technician.technician_id,
        start_time=start_time,
        estimated_duration=estimated_duration,
    )


    try:
        db.session.add(repair)
        db.session.commit()  
    except Exception as e:
        print(f"WARNING: Could not access db (scheduled): {e}", flush=True)

    

    try:
        send_repair_scheduled(
            repair.repair_id,
            repair.technician_id,
            repair.wagon_id,
            repair.track_id,
            repair.start_time,
            repair.estimated_duration
        )
    except Exception as e:
        print(f"WARNING: Could not publish Kafka event (scheduled): {e}", flush=True)

    return 200


def schedule_post(repair_schedule=None):  # noqa: E501
    """Plan repair

    This is the Connexion handler for the HTTP endpoint.
    It just reads the request body and delegates to process_schedule_repair.

    :param repair_schedule: body provided by Connexion (may be dict or bytes)
    :type repair_schedule: dict | bytes

    :rtype: tuple(body, status)
    """

    if connexion.request.is_json:
        data = connexion.request.get_json()
    else:
        # Fall back to the argument Connexion passed in (if any)
        if isinstance(repair_schedule, dict):
            data = repair_schedule
        else:
            data = {}

    status = process_schedule_repair(data)

    return None, status


def schedule_wagon_id_get(wagon_id):  # noqa: E501
    """Get schedule for a specific wagon

     # noqa: E501

    :param wagon_id: 
    :type wagon_id: str

    :rtype: Union[RepairSchedule, Tuple[RepairSchedule, int], Tuple[RepairSchedule, int, Dict[str, str]]
    """

    repair = Repair.query.filter_by(wagon_id=int(wagon_id)).first()


    if not repair:
        return jsonify({"error": "No repair scheduled for that wagon"}), 400

    result = {
        "wagon_id": repair.wagon_id,
        "track_id": repair.track_id,
        "start_time": repair.start_time,
        "estimated_duration": repair.estimated_duration
    }


    return jsonify(result), 200
