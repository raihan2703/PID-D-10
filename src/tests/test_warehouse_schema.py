import pytest
from sqlalchemy import create_engine, text
from src.warehouse.schema import init_warehouse_schema


def test_init_warehouse_schema(tmp_path):
    db_file = tmp_path / "test_dwh_schema.db"
    db_url = f"sqlite:///{db_file}"

    init_warehouse_schema(db_url)

    engine = create_engine(db_url)
    with engine.connect() as conn:
        tables = conn.execute(
            text("SELECT name FROM sqlite_master WHERE type='table'")
        ).fetchall()
        table_names = {t[0] for t in tables}

        expected = {
            "dim_location",
            "dim_device",
            "dim_time",
            "dim_alert_type",
            "fact_reading_hourly",
            "fact_alert",
            "dq_audit_log",
        }
        assert expected.issubset(table_names)
