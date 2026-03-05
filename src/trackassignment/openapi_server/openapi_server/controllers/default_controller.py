import connexion
import six
from typing import Dict
from typing import Tuple
from typing import Union

from openapi_server.db_models import db, Track, TrackAssignment as TrackAssignmentDB
from openapi_server.models.track_assignment import TrackAssignment  # OpenAPI response model
from openapi_server.models.track_assignment_request import TrackAssignmentRequest  # request model
from openapi_server.models.track_reassignment_request import TrackReassignmentRequest  # request model
from openapi_server.models.unassign_track_post_request import UnassignTrackPostRequest  # request model
from openapi_server import util
from openapi_server.producer import publish_assign_track, publish_unassign_track


# ---------- helpers ----------

def _ensure_default_track() -> Track:
    """Zorg dat er minstens één track bestaat."""
    track = Track.query.first()
    if not track:
        track = Track(capacity=10, current_load=0)
        db.session.add(track)
        db.session.commit()
    return track


def _pick_track_for_assignment(damage_type: str) -> Union[Track, None]:
    """Eenvoudige logica: neem de eerste track met vrije capaciteit."""
    _ensure_default_track()
    tracks = Track.query.all()
    for t in tracks:
        if t.current_load < t.capacity:
            return t
    return None


# ---------- endpoints ----------

def assign_track_post(track_assignment_request=None) -> \
        Union[TrackAssignment,
              Tuple[TrackAssignment, int],
              Tuple[TrackAssignment, int, Dict[str, str]]]:  # noqa: E501
    """Assign a track to a damaged wagon

    :param track_assignment_request:
    :type track_assignment_request: dict | bytes
    """

    # body parsen
    if connexion.request.is_json:
        body = TrackAssignmentRequest.from_dict(connexion.request.get_json())
    else:
        return "Invalid JSON", 400

    wagon_id = body.wagon_id
    damage_type = body.damage_type

    if wagon_id is None or damage_type is None:
        return "wagonId and damageType are required", 400

    # Idempotent: als wagon al assigned is, zelfde assignment teruggeven
    existing = TrackAssignmentDB.query.filter_by(
        wagon_id=wagon_id
        #status="assigned"
    ).first()
    if existing:
        resp = TrackAssignment(
            track_id=existing.track_id,
            estimated_wait_time="PT0S",
            wagon_id=existing.wagon_id,
            damage_type=existing.damage_type
        )
        return resp, 200

    # Track kiezen
    track = _pick_track_for_assignment(damage_type)
    if not track:
        return "No available track", 400

    # Nieuwe assignment maken
    assignment = TrackAssignmentDB(
        wagon_id=wagon_id,
        track_id=track.track_id,
        damage_type=damage_type
    )
    track.current_load += 1
    db.session.add(assignment)
    db.session.commit()

    estimated_wait = "PT1H"

    # Kafka-event uitsturen in het formaat dat Estée verwacht
    publish_assign_track(
        wagon_id=assignment.wagon_id,
        track_id=assignment.track_id,
        damage_type=assignment.damage_type,
        estimated_wait_time=estimated_wait,
    )

    resp = TrackAssignment(
        track_id=track.track_id,
        estimated_wait_time=estimated_wait,
        wagon_id=wagon_id,
        damage_type=damage_type,
    )
    return resp, 201


def track_wagon_id_get(wagon_id) -> \
        Union[TrackAssignment,
              Tuple[TrackAssignment, int],
              Tuple[TrackAssignment, int, Dict[str, str]]]:  # noqa: E501
    """Get track assignment for a specific wagon

    :param wagon_id:
    :type wagon_id: str
    """

    try:
        wagon_id_int = int(wagon_id)
    except (TypeError, ValueError):
        return "Invalid wagonId", 400

    assignment = TrackAssignmentDB.query.filter_by(
        wagon_id=wagon_id_int,
        status="assigned"
    ).first()

    if not assignment:
        return "No track assignment found", 404

    resp = TrackAssignment(
        track_id=assignment.track_id,
        estimated_wait_time="PT1H",
        wagon_id=assignment.wagon_id,
        damage_type=assignment.damage_type
    )
    return resp, 200


def track_wagon_id_reassign_post(
        wagon_id, track_reassignment_request=None) -> \
        Union[None, Tuple[None, int], Tuple[None, int, Dict[str, str]]]:  # noqa: E501
    """Reassign a wagon to a different track

    :param wagon_id:
    :type wagon_id: int
    :param track_reassignment_request:
    :type track_reassignment_request: dict | bytes
    """

    try:
        wagon_id_int = int(wagon_id)
    except (TypeError, ValueError):
        return "Invalid wagonId", 400

    if connexion.request.is_json:
        body = TrackReassignmentRequest.from_dict(connexion.request.get_json())
    else:
        return "Invalid JSON", 400

    new_track_id = body.new_track_id
    if new_track_id is None:
        return "newTrackId is required", 400

    assignment = TrackAssignmentDB.query.filter_by(
        wagon_id=wagon_id_int,
        status="assigned"
    ).first()
    if not assignment:
        return "Wagon not found or not eligible", 404

    old_track = Track.query.get(assignment.track_id)
    new_track = Track.query.get(new_track_id)

    if not new_track:
        return "New track not found", 404
    if new_track.current_load >= new_track.capacity:
        return "New track has no capacity", 400

    # load aanpassen
    if old_track and old_track.current_load > 0:
        old_track.current_load -= 1
    new_track.current_load += 1

    assignment.track_id = new_track.track_id
    db.session.commit()

    return None, 200


def unassign_track_post(unassign_track_post_request=None) -> \
        Union[None, Tuple[None, int], Tuple[None, int, Dict[str, str]]]:  # noqa: E501
    """Unassign a track from a wagon (compensation)

    :param unassign_track_post_request:
    :type unassign_track_post_request: dict | bytes
    """

    if connexion.request.is_json:
        body = UnassignTrackPostRequest.from_dict(connexion.request.get_json())
    else:
        return "Invalid JSON", 400

    wagon_id = body.wagon_id
    if wagon_id is None:
        return "wagonId is required", 400

    assignment = TrackAssignmentDB.query.filter_by(
        wagon_id=wagon_id,
        status="assigned"
    ).first()
    if not assignment:
        return "Wagon not found or not assigned", 404

    track = Track.query.get(assignment.track_id)

    assignment.status = "unassigned"
    if track and track.current_load > 0:
        track.current_load -= 1

    db.session.commit()
    
    publish_unassign_track(wagon_id=assignment.wagon_id)
   

    return None, 200
