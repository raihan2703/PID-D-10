from typing import List
from src.simulator.models import DeviceConfig, DeviceType

def create_building_devices(num_floors: int = 10) -> List[DeviceConfig]:
    """
    Creates device configurations for smart building.
    3 devices per floor: 1 smart meter, 1 HVAC unit, 1 occupancy sensor.
    For 10 floors = 30 devices total.
    """
    devices: List[DeviceConfig] = []
    for floor in range(1, num_floors + 1):
        location_id = f"FLOOR-{floor:02d}"
        
        # 1. Smart Meter (MTR-F01..MTR-F10)
        devices.append(
            DeviceConfig(
                device_id=f"MTR-F{floor:02d}",
                device_type=DeviceType.SMART_METER,
                location_id=location_id,
                floor_number=floor
            )
        )
        
        # 2. HVAC Unit (HVAC-F01..HVAC-F10)
        devices.append(
            DeviceConfig(
                device_id=f"HVAC-F{floor:02d}",
                device_type=DeviceType.HVAC,
                location_id=location_id,
                floor_number=floor
            )
        )
        
        # 3. Occupancy Sensor (OCC-F01..OCC-F10)
        devices.append(
            DeviceConfig(
                device_id=f"OCC-F{floor:02d}",
                device_type=DeviceType.OCCUPANCY,
                location_id=location_id,
                floor_number=floor
            )
        )
    return devices

def get_device_topic(device: DeviceConfig) -> str:
    """
    Constructs MQTT topic string following semantic hierarchy:
    building/floor_{01-10}/{device_type}/{device_id}
    """
    return device.topic

