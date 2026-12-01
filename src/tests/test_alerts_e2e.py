from datetime import datetime, timezone
import json
import pytest
from pyspark.sql import SparkSession
from sqlalchemy import text

from src.alerts.baseline import BaselineRepository
from src.streaming.main import StreamingApplication


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("TestAlertsE2E")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_signature_anomaly_and_peak_demand_e2e(spark, tmp_path):
    pg_db = tmp_path / "pg_live_e2e.db"
    mysql_db = tmp_path / "mysql_master_e2e.db"

    pg_url = f"sqlite:///{pg_db}"
    mysql_url = f"sqlite:///{mysql_db}"

    # Initialize and seed baseline data in MySQL repository
    repo = BaselineRepository(mysql_url)
    repo.seed_default_data(num_floors=10, default_limit_kw=450.0)

    app = StreamingApplication(
        spark=spark,
        kafka_bootstrap="dummy:9092",
        db_url=pg_url,
        mysql_url=mysql_url,
    )

    # Prepare events for Saturday 02:00 AM (night / off-peak):
    # - FLOOR-01: Anomaly with 45 kW consumption and zero occupancy (baseline mean ~7.4 kW, std ~1.5)
    # - Floors 2-10: High power 48 kW each -> total = 45 + 9*48 = 477 kW (> 450 kW contract limit)
    events = []
    # Floor 1 anomaly event
    events.append(json.dumps({
        "device_id": "MTR-F01",
        "device_type": "smart_meter",
        "location_id": "FLOOR-01",
        "timestamp": "2026-11-21T02:05:00Z",
        "data": {"power_kw": 45.0, "energy_kwh": 1000.0, "voltage_v": 220.0},
    }))
    events.append(json.dumps({
        "device_id": "OCC-F01",
        "device_type": "occupancy",
        "location_id": "FLOOR-01",
        "timestamp": "2026-11-21T02:05:00Z",
        "data": {"people_count": 0, "co2_ppm": 400.0},
    }))

    # Floors 2 through 10
    for f in range(2, 11):
        loc = f"FLOOR-{f:02d}"
        events.append(json.dumps({
            "device_id": f"MTR-F{f:02d}",
            "device_type": "smart_meter",
            "location_id": loc,
            "timestamp": "2026-11-21T02:05:00Z",
            "data": {"power_kw": 48.0, "energy_kwh": 2000.0, "voltage_v": 220.0},
        }))
        events.append(json.dumps({
            "device_id": f"OCC-F{f:02d}",
            "device_type": "occupancy",
            "location_id": loc,
            "timestamp": "2026-11-21T02:05:00Z",
            "data": {"people_count": 10, "co2_ppm": 450.0},
        }))

    raw_df = spark.createDataFrame([(e,) for e in events], ["value"])

    # Execute logical pipeline
    results = app.process_batch_pipeline(raw_df)
    alerts = results["alerts"]

    # Write alerts to PostgreSQL live_alerts table
    app.alert_sink.write_alerts(alerts)

    # Verify alerts generated
    energy_alerts = [a for a in alerts if a["alert_code"] == "ENERGY_ANOMALY"]
    peak_alerts = [a for a in alerts if a["alert_code"] == "PEAK_DEMAND"]

    assert len(energy_alerts) >= 1
    f1_alert = next(a for a in energy_alerts if a["location_id"] == "FLOOR-01")
    assert f1_alert["measured_value"] == 45.0
    assert f1_alert["z_score"] is not None
    assert abs(f1_alert["z_score"]) > 3.0
    assert f1_alert["severity"] == "CRITICAL"
    assert f1_alert["occupancy"] == 0.0

    assert len(peak_alerts) >= 1
    b_alert = peak_alerts[0]
    assert b_alert["location_id"] == "BUILDING"
    assert b_alert["measured_value"] == 477.0
    assert b_alert["threshold_value"] == 450.0

    # Verify persisted rows in PostgreSQL live_alerts table
    with app.alert_sink.engine.connect() as conn:
        saved = conn.execute(
            text("SELECT alert_code, location_id, measured_value, threshold_value, severity "
                 "FROM live_alerts ORDER BY alert_code, location_id")
        ).fetchall()
        assert len(saved) >= 2
        # Check that ENERGY_ANOMALY and PEAK_DEMAND are in the database
        codes = {r[0] for r in saved}
        assert "ENERGY_ANOMALY" in codes
        assert "PEAK_DEMAND" in codes
