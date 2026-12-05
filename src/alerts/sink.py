from datetime import datetime
from typing import Any, Dict, List
from sqlalchemy import (
    Column,
    DateTime,
    Float,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    UniqueConstraint,
    create_engine,
    text,
)
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

metadata = MetaData()

live_alerts_table = Table(
    "live_alerts",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("alert_time", DateTime(timezone=True), nullable=False),
    Column("alert_code", String(50), nullable=False),
    Column("severity", String(20), nullable=False),
    Column("location_id", String(50), nullable=False),
    Column("measured_value", Float, nullable=False),
    Column("threshold_value", Float, nullable=False),
    Column("z_score", Float, nullable=True),
    Column("occupancy", Float, nullable=True),
    Column("message", Text, nullable=False),
    Column("created_at", DateTime(timezone=True), server_default=text("CURRENT_TIMESTAMP")),
    UniqueConstraint("alert_time", "alert_code", "location_id", name="uq_live_alert"),
)


class PostgresAlertSink:
    """
    Sink for writing generated alerts into PostgreSQL live_alerts table (or SQLite in tests).
    Ensures idempotent writes via ON CONFLICT DO NOTHING / UPDATE.
    """

    def __init__(self, db_url: str):
        self.db_url = db_url
        self.engine = create_engine(db_url, pool_pre_ping=True)
        self.init_db()

    def init_db(self) -> None:
        """Initializes table schema if not already present."""
        metadata.create_all(self.engine)

    def write_alerts(self, alerts: List[Dict[str, Any]]) -> None:
        """Writes a list of alert dictionaries into the live_alerts table."""
        if not alerts:
            return

        formatted: List[Dict[str, Any]] = []
        for a in alerts:
            rec = dict(a)
            if isinstance(rec.get("alert_time"), str):
                rec["alert_time"] = datetime.fromisoformat(rec["alert_time"].replace("Z", "+00:00"))
            formatted.append(rec)

        dialect_name = self.engine.dialect.name
        with self.engine.begin() as conn:
            if dialect_name == "postgresql":
                pg_stmt = pg_insert(live_alerts_table).values(formatted)
                pg_stmt = pg_stmt.on_conflict_do_update(
                    constraint="uq_live_alert",
                    set_={
                        "severity": pg_stmt.excluded.severity,
                        "measured_value": pg_stmt.excluded.measured_value,
                        "threshold_value": pg_stmt.excluded.threshold_value,
                        "z_score": pg_stmt.excluded.z_score,
                        "occupancy": pg_stmt.excluded.occupancy,
                        "message": pg_stmt.excluded.message,
                    },
                )
                conn.execute(pg_stmt)
            elif dialect_name == "sqlite":
                sqlite_stmt = sqlite_insert(live_alerts_table).values(formatted)
                sqlite_stmt = sqlite_stmt.on_conflict_do_update(
                    index_elements=["alert_time", "alert_code", "location_id"],
                    set_={
                        "severity": sqlite_stmt.excluded.severity,
                        "measured_value": sqlite_stmt.excluded.measured_value,
                        "threshold_value": sqlite_stmt.excluded.threshold_value,
                        "z_score": sqlite_stmt.excluded.z_score,
                        "occupancy": sqlite_stmt.excluded.occupancy,
                        "message": sqlite_stmt.excluded.message,
                    },
                )
                conn.execute(sqlite_stmt)
            else:
                for rec in formatted:
                    conn.execute(live_alerts_table.insert().values(**rec))
