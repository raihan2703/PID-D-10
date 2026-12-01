import os
import sys
from datetime import datetime, timedelta, timezone
from src.warehouse.hourly_etl import HourlyWarehouseETL


def main():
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

    start_env = os.environ.get("START_TIME")
    end_env = os.environ.get("END_TIME")

    etl = HourlyWarehouseETL(
        mongo_uri=mongo_uri,
        mongo_db=mongo_db,
        pg_url=pg_url,
    )

    if start_env and end_env:
        start_time = datetime.fromisoformat(start_env.replace("Z", "+00:00"))
        end_time = datetime.fromisoformat(end_env.replace("Z", "+00:00"))
    elif len(sys.argv) >= 3:
        start_time = datetime.fromisoformat(sys.argv[1].replace("Z", "+00:00"))
        end_time = datetime.fromisoformat(sys.argv[2].replace("Z", "+00:00"))
    else:
        now_utc = datetime.now(timezone.utc)
        curr_hour_start = now_utc.replace(minute=0, second=0, microsecond=0)
        prev_hour_start = curr_hour_start - timedelta(hours=1)

        # In production batch ETL, the previous completed hour is processed.
        # If the previous hour has no records (e.g. system started within the current hour),
        # automatically fall back to the current active hour so live streaming data is captured.
        prev_records = etl.extract_raw_records(prev_hour_start, curr_hour_start)
        if len(prev_records) > 0:
            start_time = prev_hour_start
            end_time = curr_hour_start
        else:
            start_time = curr_hour_start
            end_time = curr_hour_start + timedelta(hours=1)

    print(f"Starting Hourly Warehouse ETL from {start_time} to {end_time}...")
    print(f"MongoDB: {mongo_uri} [{mongo_db}.raw_telemetry]")
    print(f"PostgreSQL Star Schema: {pg_host}:{pg_port}/{pg_db}")

    report = etl.run_hourly_pipeline(start_time, end_time)
    print(f"Pipeline executed successfully! Data Quality Report: {report.to_dict()}")


if __name__ == "__main__":
    main()
