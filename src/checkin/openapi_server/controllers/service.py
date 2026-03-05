from openapi_server.producer import send_checkin_cancelled_event, send_wagon_location_updated, send_wagon_status_updated
from openapi_server.db_models import db, Wagon
from flask import jsonify
import connexion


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

    # Optie 1: delete id
    db.session.delete(wagon)
    db.session.commit()

    # Optie 2: keep id, but change status (cancelled is not supported, this could be an alternative)
    # wagon.status = "cancelled"
    # db.session.commit()

    try:
        send_checkin_cancelled_event(wagon_id, reason="Cancelled via API")
        print(f"CheckInCancelled event sent for wagon {wagon_id}", flush=True)
    except Exception as e:
        print(f"Failed to send CheckInCancelled event for wagon {wagon_id}: {e}", flush=True)


    return '', 200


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

    try:
        if connexion.request.is_json:
            data = connexion.request.get_json()
        else:
            data = body
    except RuntimeError:
        # Geen request context beschikbaar (bijv. vanuit Kafka consumer)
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

    result = {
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

    return jsonify(result), 200
