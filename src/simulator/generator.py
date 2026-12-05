import math
import random
from datetime import datetime, timezone
from typing import Any, Dict, Optional
from src.simulator.models import DeviceConfig, DeviceType, TelemetryEnvelope

class TelemetryGenerator:
    """
    Generates realistic IoT telemetry for office building devices with diurnal patterns.
    """
    def __init__(self, seed: Optional[int] = None):
        self._rng = random.Random(seed)
        self._cumulative_energy: Dict[str, float] = {}
        self._last_timestamp: Dict[str, datetime] = {}

    def _get_activity_factor(self, dt: datetime) -> float:
        """
        Calculates diurnal activity factor [0.0, 1.0] based on day of week and hour.
        Workdays (Mon-Fri) 08:00-17:00 have high activity.
        """
        is_weekend = dt.weekday() >= 5
        hour = dt.hour + dt.minute / 60.0

        if is_weekend:
            return 0.05
        
        if 8.0 <= hour <= 17.0:
            dist = abs(hour - 12.5) / 4.5
            factor = 0.70 + 0.25 * math.cos(dist * (math.pi / 2))
            return max(0.50, min(1.0, factor))
        elif 7.0 <= hour < 8.0 or 17.0 < hour <= 19.0:
            return 0.25
        else:
            return 0.05

    def generate_reading(
        self,
        device: DeviceConfig,
        dt: Optional[datetime] = None
    ) -> TelemetryEnvelope:
        if dt is None:
            # Respect local system / host timezone (e.g. WIB / Asia/Jakarta)
            dt = datetime.now().astimezone()
        elif dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)

        activity = self._get_activity_factor(dt)
        data: Dict[str, Any] = {}

        if device.device_type == DeviceType.SMART_METER:
            base_kw = 8.0 + (device.floor_number * 0.5)
            peak_kw = 35.0 + (activity * 35.0) + self._rng.uniform(-2.0, 3.0)
            power_kw = round(max(5.0, min(80.0, base_kw + (peak_kw - base_kw) * activity)), 2)

            voltage_v = round(max(210.0, min(230.0, self._rng.gauss(220.0, 2.0))), 1)

            if device.device_id not in self._cumulative_energy:
                self._cumulative_energy[device.device_id] = 10000.0 + device.floor_number * 500.0
                self._last_timestamp[device.device_id] = dt
                delta_hours = 1.0 / 3600.0
            else:
                last_dt = self._last_timestamp[device.device_id]
                delta_sec = max(0.0, (dt - last_dt).total_seconds())
                delta_hours = delta_sec / 3600.0
                self._last_timestamp[device.device_id] = dt

            self._cumulative_energy[device.device_id] += power_kw * delta_hours
            energy_kwh = round(self._cumulative_energy[device.device_id], 4)

            data = {
                "power_kw": power_kw,
                "energy_kwh": energy_kwh,
                "voltage_v": voltage_v
            }

        elif device.device_type == DeviceType.HVAC:
            is_on = activity > 0.20
            status = "ON" if is_on else "OFF"
            setpoint_c = round(self._rng.uniform(21.0, 23.5), 1)

            if is_on:
                supply_temp_c = round(max(16.0, min(28.0, setpoint_c - self._rng.uniform(1.5, 3.5))), 1)
            else:
                supply_temp_c = round(max(16.0, min(28.0, 24.5 + self._rng.uniform(0.5, 2.0))), 1)

            data = {
                "setpoint_c": setpoint_c,
                "supply_temp_c": supply_temp_c,
                "status": status
            }

        elif device.device_type == DeviceType.OCCUPANCY:
            if activity > 0.20:
                base_people = int(activity * 100 + self._rng.randint(-5, 15))
                people_count = max(5, min(150, base_people))
                co2_ppm = round(max(400.0, min(1500.0, 450.0 + (people_count * 5.5) + self._rng.uniform(-20.0, 30.0))), 1)
            else:
                people_count = self._rng.randint(0, 3)
                co2_ppm = round(max(400.0, min(1500.0, 410.0 + self._rng.uniform(0.0, 25.0))), 1)

            data = {
                "people_count": people_count,
                "co2_ppm": co2_ppm
            }

        iso_ts = dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

        return TelemetryEnvelope(
            device_id=device.device_id,
            device_type=device.device_type.value,
            location_id=device.location_id,
            timestamp=iso_ts,
            data=data
        )

