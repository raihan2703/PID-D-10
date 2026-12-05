import copy
import random
from typing import List, Optional
from src.simulator.models import DirtyDataConfig, InjectionStats, TelemetryEnvelope

class DirtyDataInjector:
    """
    Injects controlled dirty data (out-of-range, missing/null, duplicates)
    into telemetry envelopes and tracks injection statistics.
    """
    def __init__(self, config: Optional[DirtyDataConfig] = None, seed: Optional[int] = None):
        self.config = config or DirtyDataConfig()
        self._rng = random.Random(seed)
        self.stats = InjectionStats()

    def reset_stats(self) -> None:
        self.stats = InjectionStats()

    def inject(self, envelope: TelemetryEnvelope) -> List[TelemetryEnvelope]:
        self.stats.total_generated += 1
        data = copy.deepcopy(envelope.data)
        device_type = envelope.device_type

        # 1. Out-of-range check
        if self._rng.random() < self.config.p_out_of_range:
            self.stats.injected_out_of_range += 1
            if device_type == "smart_meter":
                if self._rng.random() < 0.5:
                    data["voltage_v"] = self._rng.choice([0.0, 999.0])
                else:
                    data["power_kw"] = self._rng.choice([-15.0, 650.0])
            elif device_type == "hvac":
                data["supply_temp_c"] = self._rng.choice([-20.0, 95.0])
            elif device_type == "occupancy":
                if self._rng.random() < 0.5:
                    data["people_count"] = self._rng.choice([-10, 800])
                else:
                    data["co2_ppm"] = 10000.0

        # 2. Missing / Null check
        if self._rng.random() < self.config.p_missing:
            self.stats.injected_missing += 1
            if device_type == "smart_meter":
                data["power_kw"] = None
            elif device_type == "hvac":
                data["supply_temp_c"] = None
            elif device_type == "occupancy":
                data["people_count"] = None

        # 3. Cumulative energy_kwh drop / reset check (smart_meter only)
        if (
            device_type == "smart_meter"
            and data.get("energy_kwh") is not None
            and self._rng.random() < self.config.p_energy_drop
        ):
            self.stats.injected_energy_drop += 1
            current_kwh = float(data["energy_kwh"])
            # Drop sharply below prior cumulative total to simulate reset/fault
            if current_kwh > 0.0:
                data["energy_kwh"] = round(current_kwh * self._rng.uniform(0.05, 0.35), 4)
            else:
                data["energy_kwh"] = 0.0

        transformed = TelemetryEnvelope(
            device_id=envelope.device_id,
            device_type=envelope.device_type,
            location_id=envelope.location_id,
            timestamp=envelope.timestamp,
            data=data
        )

        # 3. Duplicate check
        if self._rng.random() < self.config.p_duplicate:
            self.stats.injected_duplicate += 1
            dup = TelemetryEnvelope(
                device_id=transformed.device_id,
                device_type=transformed.device_type,
                location_id=transformed.location_id,
                timestamp=transformed.timestamp,
                data=copy.deepcopy(transformed.data)
            )
            return [transformed, dup]

        return [transformed]

