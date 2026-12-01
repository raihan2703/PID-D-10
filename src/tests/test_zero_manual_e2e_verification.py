"""
End-to-End Zero-Manual Verification Test Suite.
Validates the entire data pipeline flow from simulator telemetry, MQTT/Kafka bridge,
raw storage archival, Spark streaming aggregation & anomaly alerting,
batch warehouse ETL & data quality audit, rolling baseline calculation,
to Grafana dashboard SQL visual queries.
"""
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import mongomock
import pytest
from sqlalchemy import create_engine, select, text
import yaml  # type: ignore[import-untyped]

from src.scripts.seed_historical_data import seed_all_historical_data
from unittest.mock import MagicMock
from src.alerts.baseline import BaselineRepository
from src.alerts.detector import AnomalyDetector
from src.alerts.sink import PostgresAlertSink
from src.bridge.bridge import MqttToKafkaBridge
from src.simulator.devices import create_building_devices
from src.simulator.generator import TelemetryGenerator
from src.simulator.injector import DirtyDataInjector
from src.simulator.models import DirtyDataConfig
from src.storage.mongo import MongoTelemetryStore
from src.streaming.postgres_sink import PostgresLiveSink
from src.warehouse.baseline_calculator import RollingBaselineCalculator
from src.warehouse.dq_inspector import DataQualityInspector
from src.warehouse.schema import (
    dq_audit_log_table,
    fact_alert_table,
    fact_reading_hourly_table,
    init_warehouse_schema,
)


PROJ_ROOT = Path(__file__).resolve().parent.parent if (Path(__file__).resolve().parent.parent / "docker-compose.yml").exists() else Path(__file__).resolve().parent.parent.parent


def test_docker_compose_services_completeness():
    """Validates that all required core services and automated init containers exist in docker-compose.yml."""
    dc_path = PROJ_ROOT / "docker-compose.yml"
    assert dc_path.exists(), f"docker-compose.yml not found at {dc_path}"

    with open(dc_path, "r", encoding="utf-8") as f:
        dc_config = yaml.safe_load(f)

    services = dc_config.get("services", {})
    required_services = [
        "mosquitto",
        "kafka",
        "bridge",
        "simulator",
        "raw-sink",
        "mongodb",
        "mysql",
        "spark-streaming",
        "postgres",
        "airflow",
        "grafana",
        "init-setup",
    ]

    for s in required_services:
        assert s in services, f"Required service '{s}' missing from docker-compose.yml"

    # Verify healthchecks are configured for database dependencies
    assert "healthcheck" in services["postgres"], "postgres missing healthcheck"
    assert "healthcheck" in services["mysql"], "mysql missing healthcheck"

    # Verify Grafana port and provisioning mounts
    grafana = services["grafana"]
    assert "3000:3000" in grafana.get("ports", []), "Grafana port 3000 missing"
    assert any("datasources" in v for v in grafana.get("volumes", [])), "Datasources mount missing"
    assert any("dashboards" in v for v in grafana.get("volumes", [])), "Dashboards mount missing"


def test_zero_manual_complete_end_to_end_pipeline(tmp_path):
    """
    Executes a complete end-to-end data lifecycle in a self-contained environment:
    1. Simulator + Injector -> 2. Bridge -> 3. MongoDB Raw Storage ->
    4. Streaming Windowing & Alerts -> 5. Batch Warehouse ETL ->
    6. Rolling Baseline -> 7. Grafana Dashboard Queries.
    """
    pg_file = tmp_path / "e2e_dwh.db"
    mysql_file = tmp_path / "e2e_master.db"
    pg_url = f"sqlite:///{pg_file}"
    mysql_url = f"sqlite:///{mysql_file}"

    # 1. Initialize DB schemas
    init_warehouse_schema(pg_url)
    live_sink = PostgresLiveSink(pg_url)
    alert_sink = PostgresAlertSink(pg_url)
    baseline_repo = BaselineRepository(mysql_url)
    baseline_repo.seed_default_data(num_floors=10, default_limit_kw=450.0)

    mock_client = mongomock.MongoClient()
    mongo_store = MongoTelemetryStore(client=mock_client, db_name="smart_building", collection_name="raw_telemetry")

    now = datetime.now(timezone.utc).replace(microsecond=0)

    # 2. Simulator produces telemetry with controlled dirty data
    devices = create_building_devices(num_floors=10)
    assert len(devices) == 30

    generator = TelemetryGenerator(seed=123)
    injector = DirtyDataInjector(
        DirtyDataConfig(p_out_of_range=0.1, p_missing=0.1, p_duplicate=0.05),
        seed=123,
    )

    raw_envelopes = []
    for dev in devices:
        telemetry = generator.generate_reading(dev, dt=now)
        injected = injector.inject(telemetry)
        for t in injected:
            raw_envelopes.append({
                "device_id": t.device_id,
                "device_type": t.device_type,
                "location_id": t.location_id,
                "timestamp": t.timestamp,
                "data": dict(t.data),
            })

    assert len(raw_envelopes) >= 30

    # 3. Ingestion Bridge converts MQTT to Kafka envelopes
    mock_mqtt = MagicMock()
    mock_producer = MagicMock()
    bridge = MqttToKafkaBridge(
        mqtt_client=mock_mqtt,
        kafka_producer=mock_producer,
        kafka_topic="building-telemetry",
    )
    kafka_messages = []
    for env in raw_envelopes:
        mqtt_topic = f"building/{env['location_id'].lower()}/{env['device_type']}/{env['device_id']}"
        payload_bytes = json.dumps(env).encode("utf-8")
        msg = MagicMock()
        msg.topic = mqtt_topic
        msg.payload = payload_bytes
        bridge.on_mqtt_message(mock_mqtt, None, msg)
        kafka_messages.append(env)

    assert bridge.messages_forwarded == len(raw_envelopes)
    assert mock_producer.send.call_count == len(raw_envelopes)

    # 4. Raw Storage saves envelopes to MongoDB
    inserted_count = mongo_store.insert_batch(kafka_messages)
    assert inserted_count == len(kafka_messages)
    assert mongo_store.collection.count_documents({}) == len(kafka_messages)

    # 5. Data Quality Inspection: Audit dirty data (duplicates, missing, out-of-range)
    dq_inspector = DataQualityInspector()
    flat_df = dq_inspector.flatten_mongo_records(kafka_messages)
    cleaned_df, dq_report = dq_inspector.inspect_and_cleanse(flat_df)
    assert dq_report.total_records == len(kafka_messages)
    assert (dq_report.out_of_range_count + dq_report.missing_null_count + dq_report.duplicate_count) > 0
    assert dq_report.clean_records_count > 0

    # 6. Real-Time Streaming Window Aggregation & Live Sink to PostgreSQL
    win_start = now - timedelta(minutes=1)
    win_end = now
    floor_power = {}
    for _, row in cleaned_df.iterrows():
        if row.get("device_type") == "smart_meter":
            loc = row["location_id"]
            p = row["power_kw"] or 0.0
            floor_power[loc] = floor_power.get(loc, 0.0) + p

    pg_engine = create_engine(pg_url)
    with pg_engine.begin() as conn:
        for loc, p_val in floor_power.items():
            conn.execute(
                text("""
                INSERT INTO live_window_metrics (
                    window_start, window_end, window_duration, location_id,
                    avg_power_kw, max_energy_kwh, avg_occupancy, avg_temp_c, avg_co2_ppm
                ) VALUES (
                    :w_start, :w_end, '1m', :loc, :power, 10000.0, 30.0, 22.0, 500.0
                )
                """),
                {"w_start": win_start, "w_end": win_end, "loc": loc, "power": p_val},
            )

    # 7. Signature Anomaly & Peak Demand Alerting
    detector = AnomalyDetector(baseline_repo=baseline_repo, z_threshold=3.0, contract_limit_kw=450.0)

    # Simulate an energy anomaly on FLOOR-03 (high power, empty occupancy)
    test_windows = [
        {
            "window_start": win_start,
            "window_end": win_end,
            "window_duration": "15m",
            "location_id": "FLOOR-03",
            "avg_power_kw": 85.0,  # Far above baseline ~8 kW at night
            "avg_occupancy": 0.0,
        },
        {
            "window_start": win_start,
            "window_end": win_end,
            "window_duration": "15m",
            "location_id": "FLOOR-10",
            "avg_power_kw": 400.0,  # Combined with 85.0 kW = 485.0 kW > 450.0 kW contract
            "avg_occupancy": 50.0,
        },
    ]
    alerts = detector.detect_anomalies(test_windows)
    assert len(alerts) >= 2
    alert_codes = [a["alert_code"] for a in alerts]
    assert "ENERGY_ANOMALY" in alert_codes
    assert "PEAK_DEMAND" in alert_codes

    # Sink alerts to PostgreSQL live_alerts
    alert_sink.write_alerts(alerts)

    # 8. Seed 7-Day Historical Data to Populate Star Schema & Metrics
    seed_all_historical_data(
        mongo_uri="mongodb://dummy:27017",
        mongo_db_name="smart_building",
        pg_url=pg_url,
        mysql_url=mysql_url,
        num_floors=10,
        num_days=7,
        as_of=now,
        mongo_client=mock_client,
    )

    # 9. Verify Grafana Dashboard Queries All Run Successfully on this End-to-End Database
    dash_file = (PROJ_ROOT / "src" / "dashboard" / "dashboards" / "smart_building_dashboard.json") if (PROJ_ROOT / "src" / "dashboard").exists() else (PROJ_ROOT / "config" / "grafana" / "dashboards" / "smart_building_dashboard.json")
    with open(dash_file, "r", encoding="utf-8") as f:
        dash_data = json.load(f)

    with pg_engine.connect() as conn:
        for panel in dash_data.get("panels", []):
            if panel.get("type") == "row":
                continue
            for target in panel.get("targets", []):
                sql_str = target.get("rawSql")
                assert sql_str, f"Panel '{panel.get('title')}' is missing rawSql"
                res = conn.execute(text(sql_str))
                assert res is not None
