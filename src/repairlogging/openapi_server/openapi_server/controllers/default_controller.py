import connexion
from typing import Dict, Tuple, Union, List

from openapi_server.models.repair_log import RepairLog  # request/response model
from openapi_server import util

# === In-memory mock storage ===
# key = wagonId (str), value = list[RepairLog]
_MOCK_REPAIRS: Dict[str, List[RepairLog]] = {}


def repairlog_post(repair_log=None) -> \
        Union[None, Tuple[None, int], Tuple[None, int, Dict[str, str]]]:  # noqa: E501
    """Log Repair (mock)

    POST /repairLog
    We bewaren de repairlog gewoon in geheugen.
    """

    # Body parsen naar RepairLog model
    if connexion.request.is_json:
        body = RepairLog.from_dict(connexion.request.get_json())
    else:
        return "Invalid JSON", 400

    # wagonId is verplicht voor onze mock
    wagon_id = body.wagon_id
    if not wagon_id:
        return "wagonId is required", 400

    # Sla op in in-memory dict
    logs_for_wagon = _MOCK_REPAIRS.setdefault(str(wagon_id), [])
    logs_for_wagon.append(body)

    print(f"[RepairLogging] Mock: stored repair log for wagon {wagon_id}", flush=True)

    # Voor een echte API zou je 201 + body teruggeven.
    # Voor de mock is 201 zonder body ook oké.
    return None, 201


def repairlog_wagon_id_get(wagon_id) -> \
        Union[List[RepairLog],
              Tuple[List[RepairLog], int],
              Tuple[List[RepairLog], int, Dict[str, str]]]:  # noqa: E501
    """Get repair history for a wagon (mock)

    GET /repairLog/{wagonId}
    Geeft alle in-memory logs terug.
    """

    # wagon_id komt als path string binnen -> we gebruiken gewoon str(...)
    wagon_key = str(wagon_id)

    logs = _MOCK_REPAIRS.get(wagon_key, [])

    print(f"[RepairLogging] Mock: returning {len(logs)} logs for wagon {wagon_key}", flush=True)

    # Connexion kan een list van model-objects direct naar JSON serialiseren
    return logs, 200
