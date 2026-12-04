from sqlalchemy import (
    Boolean,
    Column,
    DateTime,
    Float,
    ForeignKey,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    UniqueConstraint,
    create_engine,
    text,
)

metadata = MetaData()

dim_location_table = Table(
    "dim_location",
    metadata,
    Column("location_key", Integer, primary_key=True, autoincrement=True),
    Column("location_id", String(50), unique=True, nullable=False),
    Column("floor_number", Integer, nullable=False),
    Column("zone_type", String(50), server_default="MIXED"),
    Column("area_sqm", Float, server_default="1000.0"),
    Column("created_at", DateTime(timezone=True), server_default=text("CURRENT_TIMESTAMP")),
)

dim_device_table = Table(
    "dim_device",
    metadata,
    Column("device_key", Integer, primary_key=True, autoincrement=True),
    Column("device_id", String(50), unique=True, nullable=False),
    Column("device_type", String(50), nullable=False),
    Column("location_key", Integer, ForeignKey("dim_location.location_key"), nullable=True),
    Column("specifications", Text, nullable=True),
    Column("created_at", DateTime(timezone=True), server_default=text("CURRENT_TIMESTAMP")),
)

dim_time_table = Table(
    "dim_time",
    metadata,
    Column("time_key", Integer, primary_key=True, autoincrement=True),
    Column("timestamp", DateTime(timezone=True), unique=True, nullable=False),
    Column("year", Integer, nullable=False),
    Column("month", Integer, nullable=False),
    Column("day", Integer, nullable=False),
    Column("hour", Integer, nullable=False),
    Column("day_of_week", Integer, nullable=False),
    Column("is_weekend", Boolean, nullable=False),
    Column("is_holiday", Boolean, server_default="false"),
)

dim_alert_type_table = Table(
    "dim_alert_type",
    metadata,
    Column("alert_type_key", Integer, primary_key=True, autoincrement=True),
    Column("alert_code", String(50), unique=True, nullable=False),
    Column("severity", String(20), nullable=False),
    Column("description", Text, nullable=True),
)

fact_reading_hourly_table = Table(
    "fact_reading_hourly",
    metadata,
    Column("reading_key", Integer, primary_key=True, autoincrement=True),
    Column("time_key", Integer, ForeignKey("dim_time.time_key"), nullable=False),
    Column("location_key", Integer, ForeignKey("dim_location.location_key"), nullable=False),
    Column("device_key", Integer, ForeignKey("dim_device.device_key"), nullable=False),
    Column("avg_power_kw", Float, nullable=True),
    Column("max_power_kw", Float, nullable=True),
    Column("energy_kwh_delta", Float, nullable=True),
    Column("avg_occupancy", Float, nullable=True),
    Column("avg_co2_ppm", Float, nullable=True),
    Column("avg_temp_c", Float, nullable=True),
    Column("kwh_per_person", Float, nullable=True),
    Column("created_at", DateTime(timezone=True), server_default=text("CURRENT_TIMESTAMP")),
    UniqueConstraint("time_key", "location_key", "device_key", name="uq_fact_reading_hourly"),
)

fact_alert_table = Table(
    "fact_alert",
    metadata,
    Column("alert_key", Integer, primary_key=True, autoincrement=True),
    Column("time_key", Integer, ForeignKey("dim_time.time_key"), nullable=False),
    Column("location_key", Integer, ForeignKey("dim_location.location_key"), nullable=True),
    Column("device_key", Integer, ForeignKey("dim_device.device_key"), nullable=True),
    Column("alert_type_key", Integer, ForeignKey("dim_alert_type.alert_type_key"), nullable=False),
    Column("measured_value", Float, nullable=False),
    Column("threshold_value", Float, nullable=False),
    Column("z_score", Float, nullable=True),
    Column("duration_minutes", Integer, server_default="15"),
    Column("created_at", DateTime(timezone=True), server_default=text("CURRENT_TIMESTAMP")),
)

dq_audit_log_table = Table(
    "dq_audit_log",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("batch_time", DateTime(timezone=True), nullable=False),
    Column("start_time", DateTime(timezone=True), nullable=False),
    Column("end_time", DateTime(timezone=True), nullable=False),
    Column("total_records_ingested", Integer, nullable=False),
    Column("out_of_range_count", Integer, nullable=False),
    Column("missing_null_count", Integer, nullable=False),
    Column("duplicate_count", Integer, nullable=False),
    Column("energy_drop_count", Integer, nullable=False, server_default="0"),
    Column("clean_records_count", Integer, nullable=False),
    Column("imputed_records_count", Integer, nullable=False),
    Column("quarantined_records_count", Integer, nullable=False),
    Column("details", Text, nullable=True),
    Column("created_at", DateTime(timezone=True), server_default=text("CURRENT_TIMESTAMP")),
)


def init_warehouse_schema(db_url: str) -> None:
    """Creates the Star Schema tables and audit table in PostgreSQL or SQLite."""
    engine = create_engine(db_url, pool_pre_ping=True)
    metadata.create_all(engine)
    with engine.begin() as conn:
        if engine.dialect.name == "postgresql":
            conn.execute(text(
                "ALTER TABLE dq_audit_log ADD COLUMN IF NOT EXISTS energy_drop_count INT NOT NULL DEFAULT 0;"
            ))
        elif engine.dialect.name == "sqlite":
            cols = {row[1] for row in conn.execute(text("PRAGMA table_info(dq_audit_log)")).fetchall()}
            if "energy_drop_count" not in cols:
                conn.execute(text(
                    "ALTER TABLE dq_audit_log ADD COLUMN energy_drop_count INTEGER NOT NULL DEFAULT 0"
                ))
