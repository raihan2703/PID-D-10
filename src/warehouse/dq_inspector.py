from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple
import pandas as pd  # type: ignore[import-untyped]
import numpy as np  # type: ignore[import-untyped]


@dataclass
class DataQualityReport:
    total_records: int
    out_of_range_count: int
    missing_null_count: int
    duplicate_count: int
    clean_records_count: int
    imputed_records_count: int
    quarantined_records_count: int
    energy_drop_count: int = 0

    def to_dict(self) -> Dict[str, Any]:
        return {
            "total_records": self.total_records,
            "out_of_range_count": self.out_of_range_count,
            "missing_null_count": self.missing_null_count,
            "duplicate_count": self.duplicate_count,
            "energy_drop_count": self.energy_drop_count,
            "clean_records_count": self.clean_records_count,
            "imputed_records_count": self.imputed_records_count,
            "quarantined_records_count": self.quarantined_records_count,
        }


class DataQualityInspector:
    """
    Pandas-based Data Quality inspection and cleansing engine.
    Audits 3 types of dirty data:
    1. Duplicates: Identical device_id and timestamp
    2. Missing/Null: Null values in power, temperature, or occupancy
    3. Out-of-Range: Physics-violating sensor readings
    """

    @staticmethod
    def flatten_mongo_records(documents: List[Dict[str, Any]]) -> pd.DataFrame:
        """Flattens nested MongoDB telemetry envelopes into a flat Pandas DataFrame."""
        rows = []
        for doc in documents:
            data = doc.get("data") or {}
            row = {
                "device_id": doc.get("device_id"),
                "device_type": doc.get("device_type"),
                "location_id": doc.get("location_id"),
                "timestamp": doc.get("timestamp"),
                "power_kw": data.get("power_kw"),
                "energy_kwh": data.get("energy_kwh"),
                "voltage_v": data.get("voltage_v"),
                "setpoint_c": data.get("setpoint_c"),
                "supply_temp_c": data.get("supply_temp_c"),
                "status": data.get("status"),
                "people_count": data.get("people_count"),
                "co2_ppm": data.get("co2_ppm"),
            }
            rows.append(row)
        df = pd.DataFrame(rows)
        if not df.empty and "timestamp" in df.columns:
            df["timestamp"] = pd.to_datetime(df["timestamp"])
        return df

    def inspect_and_cleanse(
        self,
        df: pd.DataFrame,
        prior_max_energy: Optional[Dict[str, float]] = None,
    ) -> Tuple[pd.DataFrame, DataQualityReport]:
        """
        Executes DQ audit and cleansing pipeline on the DataFrame.
        Returns:
            (cleaned_df, DataQualityReport)
        """
        if df.empty:
            report = DataQualityReport(
                total_records=0,
                out_of_range_count=0,
                missing_null_count=0,
                duplicate_count=0,
                clean_records_count=0,
                imputed_records_count=0,
                quarantined_records_count=0,
            )
            return df, report

        total_records = len(df)
        df = df.copy()

        # --- 1. Audit Duplicates ---
        dup_mask = df.duplicated(subset=["device_id", "timestamp"], keep="first")
        duplicate_count = int(dup_mask.sum())
        df_dedup = df[~dup_mask].copy()

        # --- 2. Audit Missing / Nulls ---
        # Missing values on expected payload metrics
        missing_meter = (df_dedup["device_type"] == "smart_meter") & (df_dedup["power_kw"].isna())
        missing_hvac = (df_dedup["device_type"] == "hvac") & (df_dedup["supply_temp_c"].isna())
        missing_occ = (df_dedup["device_type"] == "occupancy") & (df_dedup["people_count"].isna())
        missing_mask = missing_meter | missing_hvac | missing_occ
        missing_null_count = int(missing_mask.sum())

        # --- 3. Audit Out-of-Range ---
        bad_voltage = df_dedup["voltage_v"].notna() & (
            (df_dedup["voltage_v"] <= 0.0) | (df_dedup["voltage_v"] >= 900.0)
        )
        bad_power = df_dedup["power_kw"].notna() & (
            (df_dedup["power_kw"] < 0.0) | (df_dedup["power_kw"] > 500.0)
        )
        bad_temp = df_dedup["supply_temp_c"].notna() & (
            (df_dedup["supply_temp_c"] < -10.0) | (df_dedup["supply_temp_c"] > 90.0)
        )
        bad_occupancy = df_dedup["people_count"].notna() & (
            (df_dedup["people_count"] < 0) | (df_dedup["people_count"] > 500)
        )
        bad_co2 = df_dedup["co2_ppm"].notna() & (
            (df_dedup["co2_ppm"] < 200.0) | (df_dedup["co2_ppm"] > 5000.0)
        )
        bad_energy_neg = df_dedup["energy_kwh"].notna() & (df_dedup["energy_kwh"] < 0.0)

        out_of_range_mask = bad_voltage | bad_power | bad_temp | bad_occupancy | bad_co2 | bad_energy_neg
        out_of_range_count = int(out_of_range_mask.sum())

        # --- 4. Cleansing, Cumulative Drop Audit & Imputation ---
        # Discard / Quarantine unrecoverable out-of-range records
        df_valid = df_dedup[~out_of_range_mask].copy()
        quarantined_records_count = out_of_range_count

        # Detect cumulative energy_kwh drops (reset/fault) and repair via imputation
        energy_drop_count = 0
        imputed_records_count = 0
        if not df_valid.empty:
            df_valid = df_valid.sort_values(by=["device_id", "timestamp"])
            meter_energy_mask = (df_valid["device_type"] == "smart_meter") & df_valid["energy_kwh"].notna()
            if meter_energy_mask.any():
                drop_indices: List[Any] = []
                for dev_id, grp in df_valid.loc[meter_energy_mask].groupby("device_id"):
                    dev_key = str(dev_id)
                    running_max = (
                        prior_max_energy.get(dev_key, float("-inf"))
                        if prior_max_energy is not None
                        else float("-inf")
                    )
                    for idx, val in grp["energy_kwh"].items():
                        fval = float(val)
                        if fval < running_max:
                            drop_indices.append(idx)
                        else:
                            running_max = fval
                    if prior_max_energy is not None and running_max > float("-inf"):
                        prior_max_energy[dev_key] = running_max

                energy_drop_count = len(drop_indices)
                if energy_drop_count > 0:
                    df_valid.loc[drop_indices, "energy_kwh"] = np.nan

            col_device_map = {
                "power_kw": "smart_meter",
                "energy_kwh": "smart_meter",
                "voltage_v": "smart_meter",
                "supply_temp_c": "hvac",
                "people_count": "occupancy",
                "co2_ppm": "occupancy",
            }

            for col, expected_type in col_device_map.items():
                if col in df_valid.columns:
                    type_mask = df_valid["device_type"] == expected_type
                    na_before = int(df_valid.loc[type_mask, col].isna().sum())
                    if na_before > 0:
                        filled = (
                            df_valid.loc[type_mask]
                            .groupby("device_id")[col]
                            .transform(lambda s: s.ffill().bfill())
                        )
                        if filled.isna().any():
                            median_val = df_valid.loc[type_mask, col].median()
                            if pd.isna(median_val):
                                median_val = 0.0
                            filled = filled.fillna(median_val)
                        df_valid.loc[type_mask, col] = filled
                        imputed_records_count += na_before

        clean_records_count = len(df_valid)

        report = DataQualityReport(
            total_records=total_records,
            out_of_range_count=out_of_range_count,
            missing_null_count=missing_null_count,
            duplicate_count=duplicate_count,
            energy_drop_count=energy_drop_count,
            clean_records_count=clean_records_count,
            imputed_records_count=imputed_records_count,
            quarantined_records_count=quarantined_records_count,
        )

        return df_valid, report
