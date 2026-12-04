"""
Hourly Batch Warehouse ETL DAG (MongoDB to Pandas DQ Inspection to PostgreSQL Star Schema).
Scheduled @hourly to extract the last hour's raw records, audit data quality,
cleanse/impute recoverable data, record audit log, and load Star Schema facts.
"""
from datetime import datetime, timedelta, timezone
import os
import sys

if "/opt/airflow" not in sys.path:
    sys.path.insert(0, "/opt/airflow")

try:
    from airflow import DAG  # type: ignore[import-not-found]
    from airflow.operators.python import PythonOperator  # type: ignore[import-not-found]
    AIRFLOW_AVAILABLE = True
except ImportError:
    AIRFLOW_AVAILABLE = False


def execute_hourly_etl(**context):
    """Airflow callable that executes the hourly warehouse ETL."""
    from src.warehouse.hourly_etl import HourlyWarehouseETL

    # Compute execution time window from Airflow execution context
    if "data_interval_start" in context and "data_interval_end" in context:
        start_time = context["data_interval_start"]
        end_time = context["data_interval_end"]
    elif "execution_date" in context:
        end_time = context["execution_date"]
        start_time = end_time - timedelta(hours=1)
    else:
        end_time = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
        start_time = end_time - timedelta(hours=1)

    mongo_uri = os.environ.get("MONGO_URI", "mongodb://mongodb:27017")
    mongo_db = os.environ.get("MONGO_DB", "smart_building")

    pg_user = os.environ.get("POSTGRES_USER", "postgres")
    pg_password = os.environ.get("POSTGRES_PASSWORD", "postgres")
    pg_host = os.environ.get("POSTGRES_HOST", "postgres")
    pg_port = os.environ.get("POSTGRES_PORT", "5432")
    pg_db = os.environ.get("POSTGRES_DB", "smart_building_dwh")
    pg_url = os.environ.get(
        "POSTGRES_DB_URL",
        f"postgresql+psycopg2://{pg_user}:{pg_password}@{pg_host}:{pg_port}/{pg_db}",
    )

    etl = HourlyWarehouseETL(
        mongo_uri=mongo_uri,
        mongo_db=mongo_db,
        pg_url=pg_url,
    )

    print(f"Executing Hourly Warehouse ETL from {start_time} to {end_time}...")
    report = etl.run_hourly_pipeline(start_time, end_time)
    print(f"ETL completed successfully! DQ Report: {report.to_dict()}")
    return report.to_dict()


if AIRFLOW_AVAILABLE:
    default_args = {
        "owner": "data-engineering",
        "depends_on_past": False,
        "email_on_failure": False,
        "email_on_retry": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    }

    dag = DAG(
        dag_id="dag_hourly_etl",
        default_args=default_args,
        description="Hourly MongoDB to Pandas DQ Audit and PostgreSQL Star Schema ETL",
        schedule_interval="@hourly",
        start_date=datetime(2026, 11, 20),
        catchup=False,
        max_active_runs=1,
    )

    etl_task = PythonOperator(
        task_id="hourly_mongo_to_postgres_etl",
        python_callable=execute_hourly_etl,
        dag=dag,
    )
