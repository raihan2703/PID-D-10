#!/usr/bin/env python3
"""
7-Day Historical Data Backfill and Bootstrap Initialization Script.
Populates:
1. MongoDB raw_telemetry with realistic historical envelopes and controlled dirty data.
2. PostgreSQL Data Warehouse Star Schema (dim_location, dim_device, dim_time, dim_alert_type,
   fact_reading_hourly, fact_alert, dq_audit_log).
3. MySQL Master Database with power_contract limit (450 kW) and initial rolling 7-day
   baseline profiles (mean and stddev) calculated from the backfill.
"""
from datetime import datetime, timedelta, timezone
import json
import os
import random
import time
from typing import Any, Dict, List, Optional
from pymongo import MongoClient
from sqlalchemy import create_engine, select, text

from src.alerts.baseline import BaselineRepository
from src.alerts.sink import PostgresAlertSink
from src.simulator.devices import create_building_devices
from src.simulator.generator import TelemetryGenerator
from src.simulator.injector import DirtyDataInjector
from src.simulator.models import DirtyDataConfig
from src.streaming.postgres_sink import PostgresLiveSink
from src.warehouse.baseline_calculator import RollingBaselineCalculator
from src.warehouse.dq_inspector import DataQualityInspector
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


def seed_all_historical_data(
    mongo_uri: str = "mongodb://localhost:27017",
    mongo_db_name: str = "smart_building",
    pg_url: str = "postgresql+psycopg2://postgres:postgres@localhost:5432/smart_building_dwh",
    mysql_url: str = "mysql+pymysql://smart_user:smart_password@localhost:3306/smart_building_master",
    num_floors: int = 10,
    num_days: int = 7,
    as_of: Optional[datetime] = None,
    mongo_client: Optional[MongoClient] = None,
) -> Dict[str, int]:
    """
    Executes the bootstrap backfill across MongoDB, PostgreSQL, and MySQL.
    Returns a dictionary of record counts created.
    """
    rng = random.Random(42)
    ref_end = as_of or datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    ref_start = ref_end - timedelta(days=num_days)

    # 1. Initialize Schemas with connection retry
    last_db_err: Optional[Exception] = None
    for attempt in range(1, 15):
        try:
            init_warehouse_schema(pg_url)
            PostgresLiveSink(pg_url)
            PostgresAlertSink(pg_url)
            baseline_repo = BaselineRepository(mysql_url)
            baseline_repo.seed_default_data(num_floors=num_floors, default_limit_kw=450.0)
            break
        except Exception as e:
            last_db_err = e
            print(f"⏳ Waiting for databases to accept schema init (attempt {attempt}/15): {e}...")
            time.sleep(2.0)
    else:
        if last_db_err is not None:
            raise last_db_err

    pg_engine = create_engine(pg_url, pool_pre_ping=True)

    # Clean / reset previous run data so every startup starts with a fresh clean state
    print("🧹 Cleaning prior data records for fresh zero-state deployment...")
    with pg_engine.begin() as conn:
        dialect = pg_engine.dialect.name
        if dialect == "postgresql":
            conn.execute(text("TRUNCATE TABLE fact_reading_hourly, fact_alert, dq_audit_log, live_window_metrics, live_alerts RESTART IDENTITY CASCADE;"))
        elif dialect == "sqlite":
            for tbl in ["fact_reading_hourly", "fact_alert", "dq_audit_log", "live_window_metrics", "live_alerts"]:
                conn.execute(text(f"DELETE FROM {tbl};"))

    if mongo_client is not None:
        try:
            mongo_client[mongo_db_name]["raw_telemetry"].delete_many({})
            print("🧹 Cleared MongoDB raw_telemetry collection.")
        except Exception as e:
            print(f"⚠️ Notice on MongoDB reset: {e}")
    else:
        try:
            temp_mc: MongoClient = MongoClient(mongo_uri, serverSelectionTimeoutMS=2000)
            temp_mc[mongo_db_name]["raw_telemetry"].delete_many({})
            temp_mc.close()
            print("🧹 Cleared MongoDB raw_telemetry collection.")
        except Exception as e:
            print(f"⚠️ Notice on MongoDB reset: {e}")

    # 2. Seed Dimensions in PostgreSQL
    devices = create_building_devices(num_floors=num_floors)

    loc_key_map: Dict[str, int] = {}
    dev_key_map: Dict[str, int] = {}
    time_key_map: Dict[datetime, int] = {}

    with pg_engine.begin() as conn:
        # dim_location
        for f in range(1, num_floors + 1):
            loc_id = f"FLOOR-{f:02d}"
            existing = conn.execute(
                select(dim_location_table.c.location_key).where(
                    dim_location_table.c.location_id == loc_id
                )
            ).fetchone()
            if existing:
                loc_key_map[loc_id] = int(existing[0])
            else:
                res = conn.execute(
                    dim_location_table.insert().values(
                        location_id=loc_id,
                        floor_number=f,
                        zone_type="MIXED",
                        area_sqm=1000.0,
                    )
                )
                loc_key_map[loc_id] = int(res.inserted_primary_key[0]) if res.inserted_primary_key else f

        # dim_device
        for dev in devices:
            loc_k = loc_key_map[dev.location_id]
            existing = conn.execute(
                select(dim_device_table.c.device_key).where(
                    dim_device_table.c.device_id == dev.device_id
                )
            ).fetchone()
            if existing:
                dev_key_map[dev.device_id] = int(existing[0])
            else:
                res = conn.execute(
                    dim_device_table.insert().values(
                        device_id=dev.device_id,
                        device_type=dev.device_type.value,
                        location_key=loc_k,
                        specifications=json.dumps({"type": dev.device_type.value}),
                    )
                )
                dev_key_map[dev.device_id] = (
                    int(res.inserted_primary_key[0]) if res.inserted_primary_key else len(dev_key_map) + 1
                )

        # dim_alert_type
        alert_types = [
            ("ENERGY_ANOMALY", "HIGH", "Floor power deviates |z| > 3 from historical baseline"),
            ("PEAK_DEMAND", "CRITICAL", "Building total power consumption exceeds 450 kW contract limit"),
        ]
        for code, sev, desc in alert_types:
            existing = conn.execute(
                select(dim_alert_type_table.c.alert_type_key).where(
                    dim_alert_type_table.c.alert_code == code
                )
            ).fetchone()
            if not existing:
                conn.execute(
                    dim_alert_type_table.insert().values(
                        alert_code=code, severity=sev, description=desc
                    )
                )

        # dim_time (168 hours)
        total_hours = num_days * 24
        for h_idx in range(total_hours):
            h_dt = ref_start + timedelta(hours=h_idx)
            existing = conn.execute(
                select(dim_time_table.c.time_key).where(dim_time_table.c.timestamp == h_dt)
            ).fetchone()
            if existing:
                time_key_map[h_dt] = int(existing[0])
            else:
                dow = h_dt.weekday()
                res = conn.execute(
                    dim_time_table.insert().values(
                        timestamp=h_dt,
                        year=h_dt.year,
                        month=h_dt.month,
                        day=h_dt.day,
                        hour=h_dt.hour,
                        day_of_week=dow,
                        is_weekend=(dow >= 5),
                        is_holiday=False,
                    )
                )
                time_key_map[h_dt] = int(res.inserted_primary_key[0]) if res.inserted_primary_key else h_idx + 1

    # 3. Populate fact_reading_hourly in PostgreSQL
    facts: List[Dict[str, Any]] = []
    cum_energy = {dev.device_id: 10000.0 for dev in devices if dev.device_type.value == "smart_meter"}

    for h_idx in range(total_hours):
        h_dt = ref_start + timedelta(hours=h_idx)
        t_key = time_key_map[h_dt]
        hour = h_dt.hour
        is_wknd = h_dt.weekday() >= 5

        for f in range(1, num_floors + 1):
            loc_id = f"FLOOR-{f:02d}"
            l_key = loc_key_map[loc_id]

            # Floor power: higher floor = higher consumption, weekday daytime is peak
            if is_wknd:
                base_power = 12.0 + (f * 1.0) if (8 <= hour <= 18) else 6.0 + (f * 0.4)
                occ = rng.randint(0, 5) if (8 <= hour <= 18) else 0
            else:
                base_power = 32.0 + (f * 2.0) if (8 <= hour <= 18) else 8.0 + (f * 0.5)
                occ = rng.randint(25, 60) if (8 <= hour <= 18) else rng.randint(0, 3)

            power_kw = round(base_power + rng.uniform(-2.0, 2.0), 2)
            max_power_kw = round(power_kw * 1.15, 2)
            energy_delta = round(power_kw * 1.0, 2)

            mtr_id = f"MTR-F{f:02d}"
            cum_energy[mtr_id] += energy_delta

            temp_c = round(21.0 + rng.uniform(-1.0, 1.5), 1)
            co2_ppm = round(450.0 + (occ * 8.0) + rng.uniform(-15.0, 15.0), 1)

            kwh_pp = round(energy_delta / occ, 4) if occ > 0 else None

            # Smart meter fact
            d_mtr_key = dev_key_map[mtr_id]
            facts.append({
                "time_key": t_key,
                "location_key": l_key,
                "device_key": d_mtr_key,
                "avg_power_kw": power_kw,
                "max_power_kw": max_power_kw,
                "energy_kwh_delta": energy_delta,
                "avg_occupancy": float(occ),
                "avg_co2_ppm": co2_ppm,
                "avg_temp_c": temp_c,
                "kwh_per_person": kwh_pp,
            })

    with pg_engine.begin() as conn:
        dialect_name = pg_engine.dialect.name
        # Batch insert fact_reading_hourly
        for chunk_start in range(0, len(facts), 500):
            chunk = facts[chunk_start : chunk_start + 500]
            if dialect_name == "sqlite":
                from sqlalchemy.dialects.sqlite import insert as sqlite_insert
                stmt = sqlite_insert(fact_reading_hourly_table).values(chunk)
                stmt = stmt.on_conflict_do_update(
                    index_elements=["time_key", "location_key", "device_key"],
                    set_={"avg_power_kw": stmt.excluded.avg_power_kw},
                )
                conn.execute(stmt)
            else:
                for r in chunk:
                    conn.execute(fact_reading_hourly_table.insert().values(**r))

        # Seed sample historical alerts into fact_alert
        alert_code_rows = conn.execute(
            select(dim_alert_type_table.c.alert_type_key, dim_alert_type_table.c.alert_code)
        ).fetchall()
        alert_map = {r[1]: r[0] for r in alert_code_rows}

        # Seed realistic historical alerts across the last 4 completed hours into fact_alert
        # so Grafana Panel 9 ("Historical Alert Incidents Distribution by Hour (WIB)")
        # immediately displays 4 consecutive recent hours on startup (e.g. 6, 7, 8, 9 at 10:xx WIB).
        alert_rows: List[Dict[str, Any]] = []
        for offset_h in (4, 3, 2, 1):
            dt_h = ref_end - timedelta(hours=offset_h)
            if dt_h not in time_key_map:
                continue
            t_k = time_key_map[dt_h]
            local_h = (dt_h.hour + 7) % 24
            is_work_h = (8 <= local_h <= 17) and (dt_h.weekday() < 5)

            n_anom = rng.randint(14, 22) if is_work_h else rng.randint(2, 6)
            n_peak = rng.randint(5, 10) if is_work_h else (1 if local_h in (7, 18) else 0)

            if "ENERGY_ANOMALY" in alert_map:
                for _ in range(n_anom):
                    f_num = rng.randint(5, num_floors)
                    loc_id = f"FLOOR-{f_num:02d}"
                    mtr_id = f"MTR-F{f_num:02d}"
                    base_val = 48.0 if is_work_h else 14.5
                    thresh_val = 42.0 if is_work_h else 13.8
                    alert_rows.append({
                        "time_key": t_k,
                        "location_key": loc_key_map[loc_id],
                        "device_key": dev_key_map[mtr_id],
                        "alert_type_key": alert_map["ENERGY_ANOMALY"],
                        "measured_value": round(base_val + rng.uniform(0.5, 6.0), 2),
                        "threshold_value": thresh_val,
                        "z_score": round(rng.uniform(3.1, 6.5), 2),
                        "duration_minutes": 15,
                    })

            if "PEAK_DEMAND" in alert_map:
                for _ in range(n_peak):
                    alert_rows.append({
                        "time_key": t_k,
                        "location_key": None,
                        "device_key": None,
                        "alert_type_key": alert_map["PEAK_DEMAND"],
                        "measured_value": round(452.0 + rng.uniform(1.0, 28.0), 2),
                        "threshold_value": 450.0,
                        "z_score": None,
                        "duration_minutes": 15,
                    })

        if alert_rows:
            conn.execute(fact_alert_table.insert(), alert_rows)

        # Seed initial bootstrap rows for live_window_metrics (last 15 minutes) and live_alerts
        # so Grafana real-time panel displays immediately on startup without waiting
        now_ts = datetime.now().astimezone() if as_of is None else as_of
        gen_diurnal = TelemetryGenerator()
        for m in range(15):
            w_start = now_ts - timedelta(minutes=15 - m)
            w_end = w_start + timedelta(minutes=1)
            act_now = gen_diurnal._get_activity_factor(w_end)
            for f in range(1, num_floors + 1):
                loc_id = f"FLOOR-{f:02d}"
                base_kw = 8.0 + (f * 0.5)
                peak_kw = 35.0 + (act_now * 35.0)
                p_kw = round(max(5.0, min(80.0, base_kw + (peak_kw - base_kw) * act_now + rng.uniform(-1.0, 1.0))), 2)
                occ_f = float(int(act_now * 45.0 + rng.randint(0, 5)))
                temp = round(21.5 + rng.uniform(-0.5, 0.5), 1)
                co2 = round(450.0 + (occ_f * 6.0), 1)
                kwh_pp_live = round((p_kw * (1.0 / 60.0)) / occ_f, 4) if occ_f > 0 else None
                for dur in ["1m", "1 minute"]:
                    conn.execute(
                        text("""
                        INSERT INTO live_window_metrics (
                            window_start, window_end, window_duration, location_id,
                            avg_power_kw, max_energy_kwh, avg_occupancy, avg_temp_c, avg_co2_ppm, kwh_per_person
                        ) VALUES (:ws, :we, :wd, :loc, :p, :e, :occ, :temp, :co2, :kwh_pp)
                        ON CONFLICT DO NOTHING;
                        """),
                        {
                            "ws": w_start,
                            "we": w_end,
                            "wd": dur,
                            "loc": loc_id,
                            "p": p_kw,
                            "e": cum_energy.get(f"MTR-F{f:02d}", 10000.0),
                            "occ": occ_f,
                            "temp": temp,
                            "co2": co2,
                            "kwh_pp": kwh_pp_live,
                        },
                    )

        # Seed initial live_alerts
        conn.execute(
            text("""
            INSERT INTO live_alerts (
                alert_time, alert_code, severity, location_id,
                measured_value, threshold_value, z_score, occupancy, message
            ) VALUES 
                (:t1, 'ENERGY_ANOMALY', 'WARNING', 'FLOOR-05', 41.2, 16.0, 10.5, 0, 'Night-time anomaly: high active power with zero occupancy'),
                (:t2, 'PEAK_DEMAND', 'CRITICAL', 'FLOOR-10', 465.0, 450.0, NULL, 45, 'Total building load exceeded contract limit of 450 kW')
            ON CONFLICT DO NOTHING;
            """),
            {"t1": now_ts - timedelta(minutes=4), "t2": now_ts - timedelta(minutes=1)},
        )

    # 4. Seed Raw MongoDB Records with Controlled Dirty Data & Audit to dq_audit_log
    m_client = mongo_client or MongoClient(mongo_uri)
    col = m_client[mongo_db_name]["raw_telemetry"]

    raw_docs: List[Dict[str, Any]] = []
    # Seed representative sample envelopes across the 7 days (e.g. 1 sample every 2 hours per floor device)
    for h_idx in range(0, total_hours, 2):
        h_dt = ref_start + timedelta(hours=h_idx)
        iso_ts = h_dt.isoformat().replace("+00:00", "Z")
        for dev in devices:
            if dev.device_type.value == "smart_meter":
                f = dev.floor_number
                p_kw = 35.0 + (f * 1.5) if (8 <= h_dt.hour <= 18 and h_dt.weekday() < 5) else 8.0 + (f * 0.5)
                raw_docs.append({
                    "device_id": dev.device_id,
                    "device_type": dev.device_type.value,
                    "location_id": dev.location_id,
                    "timestamp": iso_ts,
                    "data": {
                        "power_kw": p_kw,
                        "energy_kwh": 10000.0 + f * 500.0 + (h_idx * 20.0),
                        "voltage_v": 220.0,
                    },
                })

    # Add a controlled, non-overlapping dirty batch:
    # 10 out-of-range, 10 missing nulls, 5 energy_kwh drops, 5 duplicates
    for i in range(10):
        f_num = (i % 9) + 1
        t_oor = (ref_start + timedelta(hours=i * 5, minutes=10)).isoformat().replace("+00:00", "Z")
        raw_docs.append({
            "device_id": f"MTR-F{f_num:02d}",
            "device_type": "smart_meter",
            "location_id": f"FLOOR-{f_num:02d}",
            "timestamp": t_oor,
            "data": {
                "voltage_v": 0.0 if i % 2 == 0 else 999.0,
                "power_kw": 40.0,
                "energy_kwh": 10000.0 + f_num * 500.0 + (i * 5 * 20.0) + 5.0,
            },
        })
    for i in range(10):
        f_num = (i % 9) + 1
        t_null = (ref_start + timedelta(hours=i * 5, minutes=20)).isoformat().replace("+00:00", "Z")
        raw_docs.append({
            "device_id": f"MTR-F{f_num:02d}",
            "device_type": "smart_meter",
            "location_id": f"FLOOR-{f_num:02d}",
            "timestamp": t_null,
            "data": {
                "voltage_v": 220.0,
                "power_kw": None,
                "energy_kwh": 10000.0 + f_num * 500.0 + (i * 5 * 20.0) + 10.0,
            },
        })
    for i in range(5):
        f_num = (i % 9) + 1
        t_drop = (ref_start + timedelta(hours=i * 7 + 1, minutes=30)).isoformat().replace("+00:00", "Z")
        raw_docs.append({
            "device_id": f"MTR-F{f_num:02d}",
            "device_type": "smart_meter",
            "location_id": f"FLOOR-{f_num:02d}",
            "timestamp": t_drop,
            "data": {
                "voltage_v": 220.0,
                "power_kw": 38.0,
                "energy_kwh": 50.0,  # Cumulative energy drop/reset anomaly
            },
        })
    for i in range(5):
        raw_docs.append(dict(raw_docs[i]))

    col.insert_many(raw_docs)

    # Audit the seeded raw telemetry batch so Grafana DQ Audit Row shows real injected vs caught metrics immediately
    dq_inspector = DataQualityInspector()
    _, dq_report = dq_inspector.inspect_and_cleanse(dq_inspector.flatten_mongo_records(raw_docs))
    with pg_engine.begin() as conn:
        conn.execute(
            dq_audit_log_table.insert().values(
                batch_time=datetime.now(timezone.utc),
                start_time=ref_start,
                end_time=ref_end,
                total_records_ingested=dq_report.total_records,
                out_of_range_count=dq_report.out_of_range_count,
                missing_null_count=dq_report.missing_null_count,
                duplicate_count=dq_report.duplicate_count,
                energy_drop_count=dq_report.energy_drop_count,
                clean_records_count=dq_report.clean_records_count,
                imputed_records_count=dq_report.imputed_records_count,
                quarantined_records_count=dq_report.quarantined_records_count,
                details=json.dumps({
                    "note": "Bootstrap 7-day raw telemetry DQ audit (controlled dirty injection)",
                    **dq_report.to_dict(),
                }),
            )
        )

    # 5. Compute Rolling Baselines from Backfilled Warehouse & Upsert to MySQL
    calculator = RollingBaselineCalculator(pg_url=pg_url, mysql_url=mysql_url)
    profiles = calculator.update_mysql_baselines(days=num_days, as_of=ref_end)

    return {
        "fact_readings": len(facts),
        "mongo_raw_telemetry": len(raw_docs),
        "mysql_baselines": len(profiles),
    }


def ensure_kafka_topics(bootstrap_servers: str = "localhost:9092", max_retries: int = 15, retry_delay: float = 2.0) -> None:
    """Ensures required Kafka topics exist without requiring manual creation, with retry."""
    from kafka.admin import KafkaAdminClient, NewTopic  # type: ignore[import-untyped]
    for attempt in range(1, max_retries + 1):
        try:
            admin = KafkaAdminClient(bootstrap_servers=bootstrap_servers, request_timeout_ms=5000)
            existing = admin.list_topics()
            topics_to_create = []
            if "building-telemetry" not in existing:
                topics_to_create.append(NewTopic(name="building-telemetry", num_partitions=3, replication_factor=1))
            if "telemetry-quarantine" not in existing:
                topics_to_create.append(NewTopic(name="telemetry-quarantine", num_partitions=1, replication_factor=1))
            if topics_to_create:
                admin.create_topics(new_topics=topics_to_create, validate_only=False)
                print(f"📦 Kafka topics initialized: {[t.name for t in topics_to_create]}")
            admin.close()
            return
        except Exception as e:
            if attempt == max_retries:
                print(f"⚠️ Kafka admin notice: {e}")
            time.sleep(retry_delay)


def main():
    kafka_servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    ensure_kafka_topics(kafka_servers)

    mongo_uri = os.environ.get("MONGO_URI", "mongodb://localhost:27017")
    mongo_db = os.environ.get("MONGO_DB", "smart_building")

    pg_user = os.environ.get("POSTGRES_USER", "postgres")
    pg_password = os.environ.get("POSTGRES_PASSWORD", "postgres")
    pg_host = os.environ.get("POSTGRES_HOST", "localhost")
    pg_port = os.environ.get("POSTGRES_PORT", "5432")
    pg_db = os.environ.get("POSTGRES_DB", "smart_building_dwh")
    pg_url = os.environ.get(
        "POSTGRES_DB_URL",
        f"postgresql+psycopg2://{pg_user}:{pg_password}@{pg_host}:{pg_port}/{pg_db}",
    )

    my_user = os.environ.get("MYSQL_USER", "smart_user")
    my_password = os.environ.get("MYSQL_PASSWORD", "smart_password")
    my_host = os.environ.get("MYSQL_HOST", "localhost")
    my_port = os.environ.get("MYSQL_PORT", "3306")
    my_db = os.environ.get("MYSQL_DB", "smart_building_master")
    mysql_url = os.environ.get(
        "MYSQL_URL",
        f"mysql+pymysql://{my_user}:{my_password}@{my_host}:{my_port}/{my_db}",
    )

    print("=================================================================")
    print("🚀 Starting 7-Day Historical Data Backfill & Bootstrap Initialization")
    print(f"MongoDB Target:    {mongo_uri} [{mongo_db}]")
    print(f"PostgreSQL Target: {pg_host}:{pg_port}/{pg_db}")
    print(f"MySQL Target:      {my_host}:{my_port}/{my_db}")
    print("=================================================================")

    counts = seed_all_historical_data(
        mongo_uri=mongo_uri,
        mongo_db_name=mongo_db,
        pg_url=pg_url,
        mysql_url=mysql_url,
        num_floors=10,
        num_days=7,
    )

    print("✅ Bootstrap Backfill Completed Successfully!")
    print(f"📊 PostgreSQL fact_reading_hourly: {counts['fact_readings']} records")
    print(f"📊 MongoDB raw_telemetry:         {counts['mongo_raw_telemetry']} documents")
    print(f"📊 MySQL baseline profiles:       {counts['mysql_baselines']} profiles updated")


if __name__ == "__main__":
    main()
