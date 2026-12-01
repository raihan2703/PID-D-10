"""
Daily Baseline Calculation DAG (PostgreSQL fact_reading_hourly to MySQL baseline_hourly_consumption).
Scheduled @daily at midnight to analyze the trailing 7 days of consumption trends,
recompute rolling mean (μ) and standard deviation (σ) per floor, hour, and day type,
and upsert the baseline profiles into MySQL for Spark streaming.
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


def execute_daily_baseline(**context):
    """Airflow callable that recalculates and updates 7-day rolling baselines."""
    from src.warehouse.baseline_calculator import RollingBaselineCalculator

    pg_user = os.environ.get("POSTGRES_USER", "postgres")
    pg_password = os.environ.get("POSTGRES_PASSWORD", "postgres")
    pg_host = os.environ.get("POSTGRES_HOST", "postgres")
    pg_port = os.environ.get("POSTGRES_PORT", "5432")
    pg_db = os.environ.get("POSTGRES_DB", "smart_building_dwh")
    pg_url = os.environ.get(
        "POSTGRES_DB_URL",
        f"postgresql+psycopg2://{pg_user}:{pg_password}@{pg_host}:{pg_port}/{pg_db}",
    )

    my_user = os.environ.get("MYSQL_USER", "smart_user")
    my_password = os.environ.get("MYSQL_PASSWORD", "smart_password")
    my_host = os.environ.get("MYSQL_HOST", "mysql")
    my_port = os.environ.get("MYSQL_PORT", "3306")
    my_db = os.environ.get("MYSQL_DB", "smart_building_master")
    mysql_url = os.environ.get(
        "MYSQL_URL",
        f"mysql+pymysql://{my_user}:{my_password}@{my_host}:{my_port}/{my_db}",
    )

    as_of = None
    if "execution_date" in context:
        as_of = context["execution_date"]
    elif "data_interval_end" in context:
        as_of = context["data_interval_end"]

    print(f"Executing Daily Baseline Calculation as of {as_of or 'now'} (7-day rolling window)...")
    calculator = RollingBaselineCalculator(pg_url=pg_url, mysql_url=mysql_url)
    profiles = calculator.update_mysql_baselines(days=7, as_of=as_of)
    print(f"Updated {len(profiles)} baseline profiles in MySQL baseline_hourly_consumption.")
    return len(profiles)


if AIRFLOW_AVAILABLE:
    default_args = {
        "owner": "data-engineering",
        "depends_on_past": False,
        "email_on_failure": False,
        "email_on_retry": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=10),
    }

    dag = DAG(
        dag_id="dag_daily_baseline",
        default_args=default_args,
        description="Recalculate 7-day rolling baseline means and stddevs to MySQL",
        schedule_interval="@daily",
        start_date=datetime(2026, 11, 20),
        catchup=False,
        max_active_runs=1,
    )

    baseline_task = PythonOperator(
        task_id="calculate_and_update_baselines",
        python_callable=execute_daily_baseline,
        dag=dag,
    )
