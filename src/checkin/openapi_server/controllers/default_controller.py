import connexion
from typing import Dict
from typing import Tuple
from typing import Union
from openapi_server.db_models import db, Wagon
from flask import jsonify, Flask, request
import uuid
from datetime import datetime
import logging
#from openapi_server.models.wagon import Wagon  # noqa: E501
from openapi_server.models.wagon_check_in import WagonCheckIn  # noqa: E501
from openapi_server.models.wagon_checkout import WagonCheckout  # noqa: E501
from openapi_server.models.wagon_tag import WagonTag  # noqa: E501
from openapi_server.models.wagon_update import WagonUpdate  # noqa: E501
from openapi_server import util

from openapi_server.producer import send_checkin_cancelled_event, send_owner_for_notif, send_wagon_checked_out
from openapi_server.producer import send_wagon_checked_in
from openapi_server.producer import send_wagon_status_updated
from openapi_server.producer import send_wagon_location_updated
from openapi_server.producer import send_wagon_tagged

from openapi_server.extensions import cache
import uuid

def wagon_to_api(wagon):
    return {
        "wagonId": wagon.wagonId,
        "arrivalTime": wagon.arrivalTime.isoformat(),
        "owner": wagon.owner,
        "repairType": wagon.repairType,
        "status": wagon.status,
        "trackLocation": wagon.trackLocation,
        "checkoutTime": wagon.checkoutTime.isoformat() if wagon.checkoutTime else None,
        "finalInspectorId": wagon.finalInspectorId,
        "rfidTag": wagon.rfidTag
    }

def cancel_checkin_wagon_id_delete(wagon_id):  # noqa: E501
    """Cancel check-in for a wagon

     # noqa: E501

    :param wagon_id: Id of the wagon to cancel check-in
    :type wagon_id: int

    :rtype: Union[None, Tuple[None, int], Tuple[None, int, Dict[str, str]]
    """
    wagon = Wagon.query.get(wagon_id)
    if not wagon:
        return jsonify({"error": "Wagon not found or not eligible for cancellation"}), 404

    # Option 1: delete id
    db.session.delete(wagon)
    db.session.commit()

    # Option 2: keep id, but change status (cancelled is not supported, this could be an alternative)
    # wagon.status = "cancelled"
    # db.session.commit()

    try:
        send_checkin_cancelled_event(wagon_id, reason="Cancelled via API")
        print(f"CheckInCancelled event sent for wagon {wagon_id}", flush=True)
    except Exception as e:
        print(f"Failed to send CheckInCancelled event for wagon {wagon_id}: {e}", flush=True)

    cache.delete("wagons:all")
    cache.delete(f"wagon:{wagon.wagonId}")

    return '', 200

def checkin_get():  # noqa: E501
    """Get a list of all checked in wagons

     # noqa: E501


    :rtype: Union[List[Wagon], Tuple[List[Wagon], int], Tuple[List[Wagon], int, Dict[str, str]]
    """
    cache_key = "wagons:all"
    cached = cache.get(cache_key)
    if cached:
        return jsonify(cached), 200
    wagons = Wagon.query.all()

    result = [wagon_to_api(w) for w in wagons]
    cache.set(cache_key, result, timeout=120)   # 2 min, less because more change possible (but should be cleared when post/put)
    return jsonify(result), 200

def checkin_post(body):  # noqa: E501
    """Check-in new wagon in the system

     # noqa: E501

    :param wagon_check_in: 
    :type wagon_check_in: dict | bytes

    :rtype: Union[Wagon, Tuple[Wagon, int], Tuple[Wagon, int, Dict[str, str]]
    """
    if connexion.request.is_json:
        data = connexion.request.get_json()
    else:
        data = body

    if "owner" not in data or "email" not in data or "repairType" not in data:
        return jsonify({"error": "Capacity Exceeded or wrong body content, missing content"}), 400

    if "wagonId" in data or "arrivalTime" in data:
        return jsonify({"error": "Capacity Exceeded or wrong body content, to much information"}), 400

    if "externWagonId" not in data:
        return jsonify({"error": "Give you organisations wagonId!"}), 400
    
    externWagonId = data.get("externWagonId") 
    owner=data.get("owner")
    email=data.get("email")

   # pattern idempotency: unique externWagonId to make sure an post is not added 2 times
    existing = Wagon.query.filter_by(externWagonId=externWagonId,owner=owner).first()
    if existing:
        return jsonify({
            "message": "Wagon already checked in",
            "wagonId": existing.wagonId,
            "externWagonId": existing.externWagonId,
            "owner": existing.owner,
            "status": existing.status,
            "arrivalTime": existing.arrivalTime.isoformat()
        }), 200

    wagon = Wagon(
        owner=data.get("owner"),
        repairType=data.get("repairType"), 
        status="checked-in",
        trackLocation="entrance",
        rfidTag="TBA",
        arrivalTime=datetime.utcnow(),
        externWagonId = externWagonId
    )

    db.session.add(wagon)
    db.session.commit()

    try:
        send_wagon_checked_in(wagon.wagonId, wagon.arrivalTime, wagon.trackLocation)
        print("Should be sended!", flush=True)
    except Exception as e:
        print(f"WARNING: Could not publish Kafka event: {e}")
    try:
        send_owner_for_notif(wagon.wagonId, wagon.owner, email)
        print("Should be sended!", flush=True)
    except Exception as e:
        print(f"WARNING: Could not publish Kafka event: {e}")

    result = wagon_to_api(wagon)
    cache.delete("wagons:all")
    cache.delete(f"wagon:{wagon.wagonId}")

    return jsonify(result), 201

def checkin_wagon_id_get(wagon_id):  # noqa: E501
    """Get information for the given wagon

     # noqa: E501

    :param wagon_id: the wagon id for which the check-in is registered
    :type wagon_id: int

    :rtype: Union[Wagon, Tuple[Wagon, int], Tuple[Wagon, int, Dict[str, str]]
    """
    cache_key = f"wagon:{wagon_id}"
    cached = cache.get(cache_key)
    if cached:
        return jsonify(cached), 200
    wagon = Wagon.query.get(wagon_id)
    if not wagon:
        return jsonify({"error": "Wagon not found"}), 404

    result = wagon_to_api(wagon)
    cache.set(cache_key, result, timeout=60)  # 10 min TTL
    return jsonify(result), 200


def checkin_wagon_id_put(wagon_id, body):  # noqa: E501
    """Update wagon information

     # noqa: E501

    :param wagon_id: the wagon id for which the check-in is registered
    :type wagon_id: int
    :param wagon_update: 
    :type wagon_update: dict | bytes

    :rtype: Union[None, Tuple[None, int], Tuple[None, int, Dict[str, str]]
    """
    wagon = Wagon.query.get(wagon_id)
    if not wagon:
        return jsonify({"error": "Wagon not found"}), 404

    if connexion.request.is_json:
        data = connexion.request.get_json()
    else:
        data = body

    old_status = wagon.status
    old_location = wagon.trackLocation
    old_final_inspector = wagon.finalInspectorId

    allowed_statuses = ["checked-in", "under-inspection", "under-repair", "ready-for-departure"]
    if "status" in data and data["status"] not in allowed_statuses:
        return jsonify({"error": "Invalid status value"}), 400
    if ("status" in data and data["status"] is None) or ("trackLocation" in data and data["trackLocation"] is None) or ("finalInspectorId" in data and data["finalInspectorId"] is None):
        return jsonify({"error": "Invalid update data"}), 400

    if "status" in data and data["status"] is not None:
        wagon.status = data["status"]

    if "trackLocation" in data and data["trackLocation"] is not None:
        wagon.trackLocation = data["trackLocation"]

    if "finalInspectorId" in data: 
        wagon.finalInspectorId = data["finalInspectorId"]
        wagon.status = "under-inspection"


    db.session.commit()

    if old_status != wagon.status:
        try:
            send_wagon_status_updated(wagon.wagonId, old_status, wagon.status)
        except Exception as e:
            print(f"WARNING: Could not publish Kafka event: {e}")

    if old_location != wagon.trackLocation:
        try:
            send_wagon_location_updated(wagon.wagonId, old_location, wagon.trackLocation)
        except Exception as e:
            print(f"WARNING: Could not publish Kafka event: {e}")

    result = wagon_to_api(wagon)
    cache.delete("wagons:all")
    cache.delete(f"wagon:{wagon.wagonId}")

    return jsonify(result), 200

# pattern idempotency: from post to put request
def checkout_wagon_id_put(wagon_id, body):  # noqa: E501
    """Check out a wagon after repair and inspection

     # noqa: E501

    :param wagon_id: Id of the wagon to check out
    :type wagon_id: int
    :param wagon_checkout: 
    :type wagon_checkout: dict | bytes

    :rtype: Union[None, Tuple[None, int], Tuple[None, int, Dict[str, str]]
    """
    wagon = Wagon.query.get(wagon_id)
    if not wagon:
        return jsonify({"error": "Wagon not found"}), 404

    if connexion.request.is_json:
        data = connexion.request.get_json()
    else:
        data = body

    if "finalInspectorId" not in data:
        return jsonify({"error": "Invalid checkout data"}), 400 

    if wagon.status == "ready-for-departure": # make sure it is not checked out twice
        return jsonify({
            "message": "Wagon already checked out",
            "wagonId": wagon.wagonId,
            "status": wagon.status,
            "checkoutTime": wagon.checkoutTime,
            "finalInspectorId": wagon.finalInspectorId
        }), 200

    wagon.status = "ready-for-departure"
    wagon.trackLocation = "exit"
    wagon.checkoutTime = data.get("checkoutTime", datetime.utcnow())
    wagon.finalInspectorId = data.get("finalInspectorId", wagon.finalInspectorId)

    db.session.commit()

    try:
            send_wagon_checked_out(wagon.wagonId, wagon.checkoutTime)
    except Exception as e:
        print(f"WARNING: Could not publish Kafka event: {e}")


    result = wagon_to_api(wagon)
    cache.delete("wagons:all")
    cache.delete(f"wagon:{wagon.wagonId}")

    return jsonify(result), 200

# pattern idempotency: from post to put request
def tag_wagon_id_put(wagon_id, body):  # noqa: E501
    """Add RFID tag to a wagon

     # noqa: E501

    :param wagon_id: Id of the wagon
    :type wagon_id: int
    :param wagon_tag: 
    :type wagon_tag: dict | bytes

    :rtype: Union[None, Tuple[None, int], Tuple[None, int, Dict[str, str]]
    """
    wagon = Wagon.query.get(wagon_id)
    if not wagon:
        return jsonify({"error": "Wagon not found"}), 404

    if connexion.request.is_json:
        data = connexion.request.get_json()
    else:
        data = body

    if "tag" not in data or not data["tag"]:
        return jsonify({"error": "Invalid tag data"}), 400
    
    new_tag = data["tag"]
    if wagon.rfidTag == new_tag: # make sure it is not set twice
        return jsonify({
            "message": "Tag already set",
            "wagonId": wagon.wagonId,
            "rfidTag": wagon.rfidTag
        }), 200
   
    wagon.rfidTag = new_tag
    db.session.commit()
    try:
        send_wagon_tagged(wagon.wagonId, wagon.rfidTag)
    except Exception as e:
        print(f"WARNING: Could not publish Kafka event: {e}")
    db.session.commit()
    result = wagon_to_api(wagon)
    cache.delete("wagons:all")
    cache.delete(f"wagon:{wagon.wagonId}")

    return jsonify(result), 200
