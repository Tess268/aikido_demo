import random

def detect_damage(report: dict):
    categories = [
        "FrameDamage",
        "ChassisCrack",
        "SideWallDent",
        "RoofDamage",
        "WheelFlatSpot",
        "WheelCrack",
        "BrakeShoeWorn",
        "BrakeSystemLeak",
        "AirHoseLeak",
        "CouplerDamage",
        "BufferWear",
        "RustCorrosion",
        "SensorFault",
        "CableDamage",
        "DoorMisalignment",
        "PanelCracks"
    ]

    selected = random.sample(categories, k=random.randint(1, 3))

    if any(c in selected for c in ["WheelCrack", "ChassisCrack", "BrakeSystemLeak"]):
        severity = "HIGH"
    elif any(c in selected for c in ["WheelFlatSpot", "AirHoseLeak", "FrameDamage"]):
        severity = "MEDIUM"
    else:
        severity = "LOW"

    return True, selected, severity
