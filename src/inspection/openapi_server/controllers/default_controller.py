import connexion
from typing import Dict
from typing import Tuple
from typing import Union

from openapi_server.controllers.service import detect_damage
from openapi_server.producer import publish_damage_detected, publish_inspection_completed, publish_inspector_updated
from openapi_server.models.inspection_report import InspectionReport  # noqa: E501
from openapi_server import util

import random
import datetime

def inspection_post(body):  # noqa: E501
    """Register wagon for inspection

     # noqa: E501

    :param inspection_report: 
    :type inspection_report: dict | bytes

    :rtype: Union[None, Tuple[None, int], Tuple[None, int, Dict[str, str]]
    """
    if connexion.request.is_json:
        request_data = connexion.request.get_json()
        inspection_report = InspectionReport.from_dict(request_data)
    else:
        inspection_report = body 
     
    if not inspection_report.wagon_id:
        return "Invalid wagon or no ID provided", 400
    
    try:
        publish_inspection_completed(request_data)
        print("InspectionCompleted published!", flush=True)
    except Exception as e:
        print(f"WARNING: Could not publish Kafka event: {e}",flush=True)

    damage_detected, categories, severity = detect_damage(request_data)

    if damage_detected:
        print(f"Damage detected for wagon {inspection_report.wagon_id}", flush=True)

        publish_damage_detected(
            wagon_id=inspection_report.wagon_id,
            damage_categories=categories,
            severity_level=severity
        )
    
    try:
        publish_inspector_updated(
                wagon_id=inspection_report.wagon_id,
                old_inspectorId="",
                new_inspectorId="846"
            )
        print(f"WagonInspectorUpdated event sent for wagon {inspection_report.wagon_id}", flush=True)
    except Exception as e:
            print(f"Failed to send WagonInspectorUpdated event: {e}", flush=True)

    print(f"Mock: Inspection for wagon {inspection_report.wagon_id} registered.")
    
    return None, 201


def inspection_wagon_id_get(wagon_id):  # noqa: E501
    """Get inspection report for a wagon

     # noqa: E501

    :param wagon_id: 
    :type wagon_id: str

    :rtype: Union[InspectionReport, Tuple[InspectionReport, int], Tuple[InspectionReport, int, Dict[str, str]]
    """
    if wagon_id == "WAGON-404":
        return "No inspection report found", 404
    
    has_damage = True
    categories = ["Bodywork", "Wheels"] if has_damage else []
    
    mock_report = InspectionReport(
        wagon_id=wagon_id,
        inspector_id=f"INSP-{random.randint(100, 999)}",
        inspection_date=datetime.datetime.now(datetime.timezone.utc).isoformat(),
        damage_found=has_damage,
        damage_categories=categories
    )

    return mock_report
