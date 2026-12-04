#!/usr/bin/env bash
set -e

# Background helper to unpause DAGs and trigger initial hourly ETL run once Airflow is ready
(
  echo "⏳ [Airflow Auto-Init] Waiting for Airflow scheduler to be fully initialized..."
  while ! airflow dags list >/dev/null 2>&1; do
    sleep 3
  done
  echo "✅ [Airflow Auto-Init] Airflow is ready! Ensuring admin/admin credentials & unpausing DAGs..."
  airflow users delete -u admin || true
  airflow users create -u admin -p admin -f Admin -l User -r Admin -e admin@example.com || true
  airflow dags unpause dag_hourly_etl || true
  airflow dags unpause dag_daily_baseline || true
  sleep 3
  echo "🚀 [Airflow Auto-Init] Triggering initial dag_hourly_etl run..."
  airflow dags trigger dag_hourly_etl || true
  echo "🎉 [Airflow Auto-Init] Initial dag_hourly_etl triggered successfully!"
) &

# Clean up any stale PID files left over from docker compose stop/restart
rm -f /opt/airflow/airflow-webserver*.pid

exec airflow standalone
