from datetime import datetime, timezone
import pytest
from sqlalchemy import text
from src.alerts.sink import PostgresAlertSink


@pytest.fixture
def alert_sink(tmp_path):
    db_file = tmp_path / "test_live_alerts.db"
    return PostgresAlertSink(f"sqlite:///{db_file}")


def test_init_db(alert_sink):
    with alert_sink.engine.connect() as conn:
        res = conn.execute(
            text("SELECT name FROM sqlite_master WHERE type='table' AND name='live_alerts'")
        ).fetchall()
        assert len(res) == 1
        assert res[0][0] == "live_alerts"


def test_write_alerts_and_deduplication(alert_sink):
    dt = datetime(2026, 11, 20, 22, 15, 0, tzinfo=timezone.utc)
    alerts = [
        {
            "alert_time": dt,
            "alert_code": "ENERGY_ANOMALY",
            "severity": "CRITICAL",
            "location_id": "FLOOR-01",
            "measured_value": 45.0,
            "threshold_value": 14.5,
            "z_score": 18.25,
            "occupancy": 0.0,
            "message": "Energy anomaly on FLOOR-01",
        },
        {
            "alert_time": dt,
            "alert_code": "PEAK_DEMAND",
            "severity": "CRITICAL",
            "location_id": "BUILDING",
            "measured_value": 475.0,
            "threshold_value": 450.0,
            "z_score": None,
            "occupancy": 120.0,
            "message": "Building peak demand exceeded",
        },
    ]

    # First write
    alert_sink.write_alerts(alerts)

    with alert_sink.engine.connect() as conn:
        rows = conn.execute(
            text("SELECT alert_code, location_id, measured_value FROM live_alerts ORDER BY alert_code")
        ).fetchall()
        assert len(rows) == 2
        assert rows[0] == ("ENERGY_ANOMALY", "FLOOR-01", 45.0)
        assert rows[1] == ("PEAK_DEMAND", "BUILDING", 475.0)

    # Re-writing same alerts (idempotent / upsert test)
    alert_sink.write_alerts(alerts)
    with alert_sink.engine.connect() as conn:
        rows = conn.execute(
            text("SELECT count(*) FROM live_alerts")
        ).fetchone()
        assert rows[0] == 2
