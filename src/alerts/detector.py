from datetime import datetime
from typing import Any, Dict, List, Optional
from pyspark.sql import DataFrame
from src.alerts.baseline import BaselineProfile, BaselineRepository
from src.alerts.sink import PostgresAlertSink


class AnomalyDetector:
    """
    Detector for:
    1. Signature Energy Anomaly (|z| > 3 against MySQL historical baseline) per floor
    2. Building Peak Demand (> 450 kW power contract limit)
    """

    def __init__(
        self,
        baseline_repo: BaselineRepository,
        z_threshold: float = 3.0,
        contract_limit_kw: Optional[float] = None,
    ):
        self.baseline_repo = baseline_repo
        self.z_threshold = z_threshold
        self._contract_limit_kw = contract_limit_kw
        self._baseline_cache: Dict[tuple, BaselineProfile] = {}
        self.refresh_cache()

    def refresh_cache(self) -> None:
        """Loads or updates the in-memory cache of baseline profiles and contract limit."""
        self._baseline_cache = self.baseline_repo.load_all_baselines()
        if self._contract_limit_kw is None:
            self.contract_limit_kw = self.baseline_repo.get_contract_limit_kw()
        else:
            self.contract_limit_kw = self._contract_limit_kw

    def detect_anomalies(self, records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """
        Analyzes a list of 15-minute windowed aggregation records and returns any generated alerts.
        """
        if not records:
            return []

        alerts: List[Dict[str, Any]] = []

        # Group records by (window_start, window_end) for building peak demand calculation
        windows: Dict[Any, List[Dict[str, Any]]] = {}

        for rec in records:
            w_start = rec.get("window_start")
            if isinstance(w_start, str):
                dt = datetime.fromisoformat(w_start.replace("Z", "+00:00"))
            elif isinstance(w_start, datetime):
                dt = w_start
            else:
                continue

            windows.setdefault(w_start, []).append(rec)

            # --- 1. Floor-Level Energy Anomaly Detection (|z| > 3) ---
            loc = str(rec.get("location_id", ""))
            power_kw = rec.get("avg_power_kw")
            if power_kw is None:
                continue

            hour = dt.hour
            is_weekend = dt.weekday() >= 5

            baseline = self.baseline_repo.get_baseline(
                location_id=loc,
                hour=hour,
                is_weekend=is_weekend,
                cache=self._baseline_cache,
            )

            mu = baseline.mean_power_kw
            sigma = max(baseline.stddev_power_kw, 0.1)  # Guard against division by zero

            z_score = (power_kw - mu) / sigma
            abs_z = abs(z_score)

            occupancy = rec.get("avg_occupancy")
            is_unoccupied = occupancy is not None and occupancy == 0

            if abs_z > self.z_threshold:
                # Severity is CRITICAL if |z| > 4 or floor is completely unoccupied at off-peak hours
                severity = "CRITICAL" if (abs_z > 4.0 or is_unoccupied) else "HIGH"
                threshold_val = round(mu + self.z_threshold * sigma, 2)
                alerts.append({
                    "alert_time": dt,
                    "alert_code": "ENERGY_ANOMALY",
                    "severity": severity,
                    "location_id": loc,
                    "measured_value": round(float(power_kw), 2),
                    "threshold_value": threshold_val,
                    "z_score": round(float(z_score), 2),
                    "occupancy": float(occupancy) if occupancy is not None else None,
                    "message": (
                        f"Energy anomaly detected on {loc}: measured {power_kw:.2f} kW "
                        f"(|z|={abs_z:.2f} > {self.z_threshold}, baseline μ={mu:.2f}, σ={sigma:.2f}) "
                        f"with occupancy={occupancy}"
                    ),
                })

        # --- 2. Building Peak Demand Detection (> 450 kW) ---
        for w_start, window_recs in windows.items():
            if isinstance(w_start, str):
                dt = datetime.fromisoformat(w_start.replace("Z", "+00:00"))
            else:
                dt = w_start

            total_building_power = sum(
                float(r["avg_power_kw"]) for r in window_recs if r.get("avg_power_kw") is not None
            )
            total_occupancy = sum(
                float(r["avg_occupancy"]) for r in window_recs if r.get("avg_occupancy") is not None
            )

            if total_building_power > self.contract_limit_kw:
                alerts.append({
                    "alert_time": dt,
                    "alert_code": "PEAK_DEMAND",
                    "severity": "CRITICAL",
                    "location_id": "BUILDING",
                    "measured_value": round(total_building_power, 2),
                    "threshold_value": float(self.contract_limit_kw),
                    "z_score": None,
                    "occupancy": round(total_occupancy, 1),
                    "message": (
                        f"Peak demand threshold exceeded: total building power {total_building_power:.2f} kW "
                        f"exceeds contract limit {self.contract_limit_kw:.2f} kW"
                    ),
                })

        return alerts

    def evaluate_batch(self, batch_df: DataFrame, alert_sink: PostgresAlertSink) -> List[Dict[str, Any]]:
        """Evaluates a PySpark batch DataFrame and writes any generated alerts to the alert sink."""
        rows = batch_df.collect()
        if not rows:
            return []

        records = [r.asDict() for r in rows]
        alerts = self.detect_anomalies(records)
        if alerts:
            alert_sink.write_alerts(alerts)
        return alerts
