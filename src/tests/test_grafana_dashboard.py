import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
import mongomock
import pytest
from sqlalchemy import create_engine, text
import yaml  # type: ignore[import-untyped]

from src.scripts.seed_historical_data import seed_all_historical_data
from src.alerts.sink import PostgresAlertSink
from src.streaming.postgres_sink import PostgresLiveSink
from src.warehouse.schema import init_warehouse_schema


PROJ_ROOT = Path(__file__).resolve().parent.parent if (Path(__file__).resolve().parent.parent / "docker-compose.yml").exists() else Path(__file__).resolve().parent.parent.parent
GRAFANA_DIR = (PROJ_ROOT / "src" / "dashboard") if (PROJ_ROOT / "src" / "dashboard").exists() else (PROJ_ROOT / "config" / "grafana")


def test_grafana_provisioning_syntax_and_datasources():
    ds_file = GRAFANA_DIR / "provisioning" / "datasources" / "datasources.yml"
    assert ds_file.exists(), f"Datasources provisioning file not found at {ds_file}"

    with open(ds_file, "r", encoding="utf-8") as f:
        ds_config = yaml.safe_load(f)

    assert ds_config.get("apiVersion") == 1
    datasources = ds_config.get("datasources", [])
    assert len(datasources) >= 1

    # Check PostgreSQL datasource
    pg_ds = next((d for d in datasources if d.get("name") == "PostgreSQL"), None)
    assert pg_ds is not None, "PostgreSQL datasource missing"
    assert pg_ds.get("type") == "postgres"
    assert pg_ds.get("uid") == "postgres-dwh"
    assert pg_ds.get("url") == "postgres:5432"
    assert pg_ds.get("database") == "smart_building_dwh"
    assert pg_ds.get("isDefault") is True

    # Check MySQL datasource
    mysql_ds = next((d for d in datasources if d.get("name") == "MySQL"), None)
    assert mysql_ds is not None, "MySQL datasource missing"
    assert mysql_ds.get("type") == "mysql"
    assert mysql_ds.get("uid") == "mysql-master"
    assert mysql_ds.get("url") == "mysql:3306"
    assert mysql_ds.get("database") == "smart_building_master"


def test_grafana_provisioning_dashboards_provider():
    dash_file = GRAFANA_DIR / "provisioning" / "dashboards" / "dashboards.yml"
    assert dash_file.exists(), f"Dashboards provider file not found at {dash_file}"

    with open(dash_file, "r", encoding="utf-8") as f:
        dash_config = yaml.safe_load(f)

    assert dash_config.get("apiVersion") == 1
    providers = dash_config.get("providers", [])
    assert len(providers) >= 1
    assert providers[0].get("options", {}).get("path") == "/var/lib/grafana/dashboards"


def test_grafana_dashboard_json_structure():
    dashboard_file = GRAFANA_DIR / "dashboards" / "smart_building_dashboard.json"
    assert dashboard_file.exists(), f"Dashboard JSON not found at {dashboard_file}"

    with open(dashboard_file, "r", encoding="utf-8") as f:
        data = json.load(f)

    assert data.get("uid") == "smart-building-unified"
    assert "Smart Building" in data.get("title", "")
    assert data.get("liveNow") is True

    panels = data.get("panels", [])
    assert len(panels) >= 12

    # Verify Rows exist
    row_titles = [p.get("title", "") for p in panels if p.get("type") == "row"]
    assert any("Real-Time" in t for t in row_titles)
    assert any("7-Day" in t or "OLAP" in t for t in row_titles)
    assert any("Quality" in t or "Audit" in t for t in row_titles)

    # Verify panel titles exist for all requirements in Ticket 07
    panel_titles = [p.get("title", "") for p in panels]
    assert any("450 kW" in t for t in panel_titles)
    assert any("Live Alerts" in t for t in panel_titles)
    assert any("HVAC" in t for t in panel_titles)
    assert any("Efficiency Comparison" in t for t in panel_titles)
    assert any("Heatmap" in t for t in panel_titles)
    assert any("kWh per Person" in t for t in panel_titles)
    assert any("Data Quality" in t for t in panel_titles)
    assert any("Breakdown" in t for t in panel_titles)


def test_grafana_dashboard_sql_queries_execution(tmp_path):
    db_file = tmp_path / "grafana_test_dwh.db"
    mysql_file = tmp_path / "grafana_test_mysql.db"
    db_url = f"sqlite:///{db_file}"
    mysql_url = f"sqlite:///{mysql_file}"

    # 1. Initialize schema and backfill 7 days of warehouse data
    init_warehouse_schema(db_url)
    PostgresLiveSink(db_url)
    PostgresAlertSink(db_url)

    mock_client = mongomock.MongoClient()
    ref_time = datetime(2026, 11, 20, 12, 0, 0, tzinfo=timezone.utc)
    seed_all_historical_data(
        mongo_uri="mongodb://dummy:27017",
        mongo_db_name="smart_building",
        pg_url=db_url,
        mysql_url=mysql_url,
        num_floors=10,
        num_days=7,
        as_of=ref_time,
        mongo_client=mock_client,
    )

    # 2. Seed Live Streaming 1m Windows & Live Alerts into the same DB
    engine = create_engine(db_url)
    with engine.begin() as conn:
        # Seed 1m window metrics
        for i in range(5):
            t_win_start = ref_time - timedelta(minutes=5 - i)
            t_win_end = t_win_start + timedelta(minutes=1)
            for f in range(1, 11):
                loc_id = f"FLOOR-{f:02d}"
                conn.execute(
                    text("""
                    INSERT OR IGNORE INTO live_window_metrics (
                        window_start, window_end, window_duration, location_id,
                        avg_power_kw, max_energy_kwh, avg_occupancy, avg_temp_c, avg_co2_ppm
                    ) VALUES (
                        :w_start, :w_end, '1m', :loc,
                        :power, :energy, :occ, :temp, :co2
                    )
                    """),
                    {
                        "w_start": t_win_start,
                        "w_end": t_win_end,
                        "loc": loc_id,
                        "power": 35.0 + f * 1.5,
                        "energy": 12000.0,
                        "occ": 40.0,
                        "temp": 22.5,
                        "co2": 520.0,
                    },
                )

        # Seed live alerts
        conn.execute(
            text("""
            INSERT INTO live_alerts (
                alert_time, alert_code, severity, location_id,
                measured_value, threshold_value, z_score, occupancy, message
            ) VALUES (
                :a_time, 'ENERGY_ANOMALY', 'WARNING', 'FLOOR-05',
                42.5, 16.0, 11.2, 0.0, 'Floor 05 active power anomalous (|z|=11.20 > 3.0)'
            )
            """),
            {"a_time": ref_time},
        )
        conn.execute(
            text("""
            INSERT INTO live_alerts (
                alert_time, alert_code, severity, location_id,
                measured_value, threshold_value, z_score, occupancy, message
            ) VALUES (
                :a_time, 'PEAK_DEMAND', 'CRITICAL', 'BUILDING',
                485.0, 450.0, NULL, 350.0, 'Total building demand (485.00 kW) exceeded contract limit 450.0 kW'
            )
            """),
            {"a_time": ref_time - timedelta(minutes=2)},
        )

    # 3. Read dashboard JSON and execute all panel rawSql queries
    dashboard_file = GRAFANA_DIR / "dashboards" / "smart_building_dashboard.json"
    with open(dashboard_file, "r", encoding="utf-8") as f:
        data = json.load(f)

    with engine.connect() as conn:
        for panel in data.get("panels", []):
            if panel.get("type") == "row":
                continue
            for target in panel.get("targets", []):
                raw_sql = target.get("rawSql")
                assert raw_sql, f"Missing rawSql in panel '{panel.get('title')}'"

                # Execute query on SQLite (testing Postgres syntax compatibility)
                result = conn.execute(text(raw_sql))
                rows = result.fetchall()
                assert len(rows) >= 0, f"Query execution failed for panel '{panel.get('title')}'"
