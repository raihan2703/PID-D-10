from datetime import datetime, timedelta, timezone
import json
from typing import Any, Dict, List, Optional
import numpy as np  # type: ignore[import-untyped]
import pandas as pd  # type: ignore[import-untyped]
from pymongo import MongoClient
from sqlalchemy import create_engine, inspect, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from src.warehouse.dq_inspector import DataQualityInspector, DataQualityReport
from src.warehouse.schema import (
    dim_alert_type_table,
    dim_device_table,
    dim_location_table,
    dim_time_table,
    dq_audit_log_table,
    fact_alert_table,
    fact_reading_hourly_table,
    init_warehouse_schema,
)


class HourlyWarehouseETL:
    """
    Batch ETL pipeline extracting raw telemetry from MongoDB,
    executing comprehensive Pandas data quality inspection and cleansing,
    and loading clean hourly aggregations into PostgreSQL Star Schema.
    """

    def __init__(
        self,
        mongo_uri: str = "mongodb://localhost:27017",
        mongo_db: str = "smart_building",
        pg_url: str = "postgresql+psycopg2://postgres:postgres@localhost:5432/smart_building_dwh",
        mongo_client: Optional[MongoClient] = None,
    ):
        self.mongo_client = mongo_client or MongoClient(mongo_uri)
        self.mongo_db = self.mongo_client[mongo_db]
        self.pg_url = pg_url
        self.engine = create_engine(pg_url, pool_pre_ping=True)
        init_warehouse_schema(pg_url)
        self.inspector = DataQualityInspector()

    def extract_raw_records(self, start_time: datetime, end_time: datetime) -> List[Dict[str, Any]]:
        """Queries raw telemetry documents within the time window [start_time, end_time)."""
        st_iso = start_time.isoformat().replace("+00:00", "Z")
        et_iso = end_time.isoformat().replace("+00:00", "Z")

        collection = self.mongo_db["raw_telemetry"]
        query = {
            "timestamp": {
                "$gte": st_iso,
                "$lt": et_iso,
            }
        }
        cursor = collection.find(query)
        return list(cursor)

    def ensure_time_dimension(self, dt: datetime, conn: Optional[Any] = None) -> int:
        """Upserts and returns the time_key for the given hourly timestamp (normalized to UTC)."""
        dt_utc = dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
        truncated = dt_utc.replace(minute=0, second=0, microsecond=0)

        def _do(connection: Any) -> int:
            row = connection.execute(
                select(dim_time_table.c.time_key).where(
                    dim_time_table.c.timestamp == truncated)
            ).fetchone()
            if row:
                return int(row[0])

            dow = truncated.weekday()
            is_wknd = dow >= 5
            ins = dim_time_table.insert().values(
                timestamp=truncated,
                year=truncated.year,
                month=truncated.month,
                day=truncated.day,
                hour=truncated.hour,
                day_of_week=dow,
                is_weekend=is_wknd,
                is_holiday=False,
            )
            res = connection.execute(ins)
            if res.inserted_primary_key:
                return int(res.inserted_primary_key[0])
            row2 = connection.execute(
                select(dim_time_table.c.time_key).where(
                    dim_time_table.c.timestamp == truncated)
            ).fetchone()
            return int(row2[0]) if row2 else 1

        if conn is not None:
            return _do(conn)
        with self.engine.begin() as c:
            return _do(c)

    def ensure_location_dimension(self, location_id: str, conn: Optional[Any] = None) -> int:
        """Upserts and returns the location_key for the given location_id."""
        def _do(connection: Any) -> int:
            row = connection.execute(
                select(dim_location_table.c.location_key).where(
                    dim_location_table.c.location_id == location_id
                )
            ).fetchone()
            if row:
                return int(row[0])

            # Extract floor number (e.g., 'FLOOR-03' -> 3)
            floor_num = 1
            parts = location_id.split("-")
            if len(parts) > 1 and parts[1].isdigit():
                floor_num = int(parts[1])

            ins = dim_location_table.insert().values(
                location_id=location_id,
                floor_number=floor_num,
                zone_type="MIXED",
                area_sqm=1000.0,
            )
            res = connection.execute(ins)
            if res.inserted_primary_key:
                return int(res.inserted_primary_key[0])
            row2 = connection.execute(
                select(dim_location_table.c.location_key).where(
                    dim_location_table.c.location_id == location_id
                )
            ).fetchone()
            return int(row2[0]) if row2 else 1

        if conn is not None:
            return _do(conn)
        with self.engine.begin() as c:
            return _do(c)

    def ensure_device_dimension(
        self, device_id: str, device_type: str, location_key: int, conn: Optional[Any] = None
    ) -> int:
        """Upserts and returns the device_key for the given device_id."""
        def _do(connection: Any) -> int:
            row = connection.execute(
                select(dim_device_table.c.device_key).where(
                    dim_device_table.c.device_id == device_id
                )
            ).fetchone()
            if row:
                return int(row[0])

            ins = dim_device_table.insert().values(
                device_id=device_id,
                device_type=device_type,
                location_key=location_key,
                specifications=json.dumps({"type": device_type}),
            )
            res = connection.execute(ins)
            if res.inserted_primary_key:
                return int(res.inserted_primary_key[0])
            row2 = connection.execute(
                select(dim_device_table.c.device_key).where(
                    dim_device_table.c.device_id == device_id
                )
            ).fetchone()
            return int(row2[0]) if row2 else 1

        if conn is not None:
            return _do(conn)
        with self.engine.begin() as c:
            return _do(c)

    def aggregate_hourly(self, clean_df: pd.DataFrame) -> pd.DataFrame:
        """Aggregates cleaned readings to hourly grain per device/location."""
        if clean_df.empty:
            return pd.DataFrame()

        df = clean_df.copy()
        df["hour_time"] = df["timestamp"].dt.floor("h")

        # Pre-compute floor-level occupancy & climate context per (hour_time, location_id)
        # because smart_meter, hvac, and occupancy sensors report under distinct device_ids.
        floor_context: Dict[tuple, Dict[str, Optional[float]]] = {}
        for (h_time, loc_id), f_group in df.groupby(["hour_time", "location_id"]):
            floor_context[(h_time, loc_id)] = {
                "avg_occupancy": float(f_group["people_count"].mean()) if f_group["people_count"].notna().any() else None,
                "avg_co2_ppm": float(f_group["co2_ppm"].mean()) if f_group["co2_ppm"].notna().any() else None,
                "avg_temp_c": float(f_group["supply_temp_c"].mean()) if f_group["supply_temp_c"].notna().any() else None,
            }

        # Group by hour, location, and device
        grouped = df.groupby(
            ["hour_time", "location_id", "device_id", "device_type"])

        records = []
        for (h_time, loc_id, dev_id, dev_type), group in grouped:
            avg_p = float(group["power_kw"].mean()
                          ) if group["power_kw"].notna().any() else None
            max_p = float(group["power_kw"].max()
                          ) if group["power_kw"].notna().any() else None

            # Calculate energy kWh delta (max - min)
            if group["energy_kwh"].notna().any():
                delta_e = float(group["energy_kwh"].max() -
                                group["energy_kwh"].min())
            else:
                delta_e = None

            ctx = floor_context.get((h_time, loc_id), {})
            avg_occ = float(group["people_count"].mean()) if group["people_count"].notna(
            ).any() else ctx.get("avg_occupancy")
            avg_co2 = float(group["co2_ppm"].mean()) if group["co2_ppm"].notna(
            ).any() else ctx.get("avg_co2_ppm")
            avg_temp = float(group["supply_temp_c"].mean(
            )) if group["supply_temp_c"].notna().any() else ctx.get("avg_temp_c")

            kwh_pp = None
            if delta_e is not None and avg_occ is not None and avg_occ > 0:
                kwh_pp = round(delta_e / avg_occ, 4)

            records.append({
                "hour_time": h_time,
                "location_id": loc_id,
                "device_id": dev_id,
                "device_type": dev_type,
                "avg_power_kw": round(avg_p, 2) if avg_p is not None else None,
                "max_power_kw": round(max_p, 2) if max_p is not None else None,
                "energy_kwh_delta": round(delta_e, 2) if delta_e is not None else None,
                "avg_occupancy": round(avg_occ, 1) if avg_occ is not None else None,
                "avg_co2_ppm": round(avg_co2, 2) if avg_co2 is not None else None,
                "avg_temp_c": round(avg_temp, 2) if avg_temp is not None else None,
                "kwh_per_person": kwh_pp,
            })

        return pd.DataFrame(records)

    def record_audit_log(
        self, start_time: datetime, end_time: datetime, report: DataQualityReport
    ) -> None:
        """Records data quality audit metrics into the dq_audit_log table."""
        with self.engine.begin() as conn:
            ins = dq_audit_log_table.insert().values(
                batch_time=datetime.now(timezone.utc),
                start_time=start_time,
                end_time=end_time,
                total_records_ingested=report.total_records,
                out_of_range_count=report.out_of_range_count,
                missing_null_count=report.missing_null_count,
                duplicate_count=report.duplicate_count,
                energy_drop_count=report.energy_drop_count,
                clean_records_count=report.clean_records_count,
                imputed_records_count=report.imputed_records_count,
                quarantined_records_count=report.quarantined_records_count,
                details=json.dumps(report.to_dict()),
            )
            conn.execute(ins)

    def run_hourly_pipeline(
        self, start_time: datetime, end_time: datetime
    ) -> DataQualityReport:
        """
        Executes the end-to-end hourly batch ETL:
        1. Extract raw records from MongoDB
        2. Pandas DQ audit and cleansing
        3. Record audit metrics to dq_audit_log
        4. Aggregate clean data and load Star Schema facts & dimensions
        """
        raw_docs = self.extract_raw_records(start_time, end_time)
        df_raw = self.inspector.flatten_mongo_records(raw_docs)
        clean_df, report = self.inspector.inspect_and_cleanse(df_raw)

        # Record audit log regardless of whether records are empty
        self.record_audit_log(start_time, end_time, report)

        # Sync any live_alerts in [start_time, end_time) into fact_alert idempotently
        self.sync_live_alerts(start_time, end_time)

        if clean_df.empty:
            return report

        # Aggregate to hourly grain
        hourly_df = self.aggregate_hourly(clean_df)

        # Load into Star Schema
        with self.engine.begin() as conn:
            for _, row in hourly_df.iterrows():
                t_key = self.ensure_time_dimension(
                    row["hour_time"].to_pydatetime(), conn=conn)
                l_key = self.ensure_location_dimension(
                    row["location_id"], conn=conn)
                d_key = self.ensure_device_dimension(
                    row["device_id"], row["device_type"], l_key, conn=conn)

                def _clean_float(val: Any) -> Optional[float]:
                    if val is None or pd.isna(val):
                        return None
                    f = float(val)
                    return None if np.isnan(f) else f

                # Upsert / insert fact_reading_hourly
                dialect_name = self.engine.dialect.name
                fact_val = {
                    "time_key": t_key,
                    "location_key": l_key,
                    "device_key": d_key,
                    "avg_power_kw": _clean_float(row["avg_power_kw"]),
                    "max_power_kw": _clean_float(row["max_power_kw"]),
                    "energy_kwh_delta": _clean_float(row["energy_kwh_delta"]),
                    "avg_occupancy": _clean_float(row["avg_occupancy"]),
                    "avg_co2_ppm": _clean_float(row["avg_co2_ppm"]),
                    "avg_temp_c": _clean_float(row["avg_temp_c"]),
                    "kwh_per_person": _clean_float(row["kwh_per_person"]),
                }

                if dialect_name == "postgresql":
                    stmt = pg_insert(
                        fact_reading_hourly_table).values(**fact_val)
                    stmt = stmt.on_conflict_do_update(
                        constraint="uq_fact_reading_hourly",
                        set_={
                            "avg_power_kw": stmt.excluded.avg_power_kw,
                            "max_power_kw": stmt.excluded.max_power_kw,
                            "energy_kwh_delta": stmt.excluded.energy_kwh_delta,
                            "avg_occupancy": stmt.excluded.avg_occupancy,
                            "avg_co2_ppm": stmt.excluded.avg_co2_ppm,
                            "avg_temp_c": stmt.excluded.avg_temp_c,
                            "kwh_per_person": stmt.excluded.kwh_per_person,
                        },
                    )
                    conn.execute(stmt)
                elif dialect_name == "sqlite":
                    stmt2 = sqlite_insert(
                        fact_reading_hourly_table).values(**fact_val)
                    stmt2 = stmt2.on_conflict_do_update(
                        index_elements=["time_key",
                                        "location_key", "device_key"],
                        set_={
                            "avg_power_kw": stmt2.excluded.avg_power_kw,
                            "max_power_kw": stmt2.excluded.max_power_kw,
                            "energy_kwh_delta": stmt2.excluded.energy_kwh_delta,
                            "avg_occupancy": stmt2.excluded.avg_occupancy,
                            "avg_co2_ppm": stmt2.excluded.avg_co2_ppm,
                            "avg_temp_c": stmt2.excluded.avg_temp_c,
                            "kwh_per_person": stmt2.excluded.kwh_per_person,
                        },
                    )
                    conn.execute(stmt2)
                else:
                    conn.execute(
                        fact_reading_hourly_table.insert().values(**fact_val))

        return report

    def ensure_alert_type_dimension(self, alert_code: str, severity: str, conn: Any) -> int:
        """Upserts and returns alert_type_key for the given alert_code."""
        row = conn.execute(
            select(dim_alert_type_table.c.alert_type_key).where(
                dim_alert_type_table.c.alert_code == alert_code
            )
        ).fetchone()
        if row:
            return int(row[0])

        res = conn.execute(
            dim_alert_type_table.insert().values(
                alert_code=alert_code,
                severity=severity,
                description=f"Auto-registered alert type {alert_code}",
            )
        )
        if res.inserted_primary_key:
            return int(res.inserted_primary_key[0])
        row2 = conn.execute(
            select(dim_alert_type_table.c.alert_type_key).where(
                dim_alert_type_table.c.alert_code == alert_code
            )
        ).fetchone()
        return int(row2[0]) if row2 else 1

    def sync_live_alerts(self, start_time: datetime, end_time: datetime) -> int:
        """
        Syncs real-time alerts from live_alerts within [start_time, end_time)
        into Star Schema fact_alert idempotently.
        """
        if not inspect(self.engine).has_table("live_alerts"):
            return 0

        inserted = 0
        with self.engine.begin() as conn:
            rows = conn.execute(
                text(
                    "SELECT alert_time, alert_code, severity, location_id, "
                    "measured_value, threshold_value, z_score "
                    "FROM live_alerts "
                    "WHERE alert_time >= :st AND alert_time < :et"
                ),
                {"st": start_time, "et": end_time},
            ).fetchall()

            for r in rows:
                raw_time, a_code, sev, loc_id, raw_m_val, raw_t_val, raw_z_val = r
                if isinstance(raw_time, str):
                    a_time = datetime.fromisoformat(
                        raw_time.replace("Z", "+00:00"))
                elif isinstance(raw_time, datetime):
                    a_time = raw_time
                else:
                    continue
                if a_time.tzinfo is None:
                    a_time = a_time.replace(tzinfo=timezone.utc)

                m_val = float(str(raw_m_val))
                t_val = float(str(raw_t_val))
                z_val = float(
                    str(raw_z_val)) if raw_z_val is not None else None

                t_key = self.ensure_time_dimension(a_time, conn=conn)
                at_key = self.ensure_alert_type_dimension(
                    str(a_code), str(sev), conn=conn)

                l_key: Optional[int] = None
                d_key: Optional[int] = None
                if loc_id and str(loc_id).startswith("FLOOR-"):
                    l_key = self.ensure_location_dimension(
                        str(loc_id), conn=conn)
                    suffix = str(loc_id).split("-")[1]
                    d_key = self.ensure_device_dimension(
                        f"MTR-F{suffix}", "smart_meter", l_key, conn=conn)

                loc_cond = (
                    fact_alert_table.c.location_key.is_(None)
                    if l_key is None
                    else (fact_alert_table.c.location_key == l_key)
                )
                existing = conn.execute(
                    select(fact_alert_table.c.alert_key).where(
                        (fact_alert_table.c.time_key == t_key)
                        & loc_cond
                        & (fact_alert_table.c.alert_type_key == at_key)
                        & (fact_alert_table.c.measured_value == m_val)
                    )
                ).fetchone()
                if existing:
                    continue

                conn.execute(
                    fact_alert_table.insert().values(
                        time_key=t_key,
                        location_key=l_key,
                        device_key=d_key,
                        alert_type_key=at_key,
                        measured_value=m_val,
                        threshold_value=t_val,
                        z_score=z_val,
                        duration_minutes=15,
                    )
                )
                inserted += 1

        return inserted
