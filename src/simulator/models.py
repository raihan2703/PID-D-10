from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, Optional

class DeviceType(str, Enum):
    SMART_METER = "smart_meter"
    HVAC = "hvac"
    OCCUPANCY = "occupancy"

@dataclass
class DeviceConfig:
    device_id: str
    device_type: DeviceType
    location_id: str
    floor_number: int
    metadata: Dict[str, Any] = field(default_factory=dict)

    @property
    def topic(self) -> str:
        return f"building/floor_{self.floor_number:02d}/{self.device_type.value}/{self.device_id}"

@dataclass
class TelemetryEnvelope:
    device_id: str
    device_type: str
    location_id: str
    timestamp: str
    data: Dict[str, Any]

@dataclass
class DirtyDataConfig:
    p_out_of_range: float = 0.05
    p_missing: float = 0.05
    p_duplicate: float = 0.03
    p_energy_drop: float = 0.0

@dataclass
class InjectionStats:
    total_generated: int = 0
    injected_out_of_range: int = 0
    injected_missing: int = 0
    injected_duplicate: int = 0
    injected_energy_drop: int = 0

