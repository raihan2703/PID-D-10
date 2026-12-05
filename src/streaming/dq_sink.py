from datetime import datetime, timedelta, timezone
import json
from typing import Any, Callable, Dict, List, Optional
from pyspark.sql import DataFrame
from sqlalchemy import create_engine

from src.warehouse.dq_inspector import DataQualityInspector, DataQualityReport
from src.warehouse.schema import dq_audit_log_table, init_warehouse_schema


class StreamingDQSink:
    """
    Real-time Data Quality auditor for PySpark Structured Streaming micro-batches.
    Reuses DataQualityInspector to audit live telemetry (out-of-range, missing/null,
    duplicates, and cumulative energy_kwh drops across batches) and persists reports
    into dq_audit_log so Grafana DQ panels update continuously in real time.
    """

    def __init__(self, db_url: str):
        self.db_url = db_url
        self.engine = create_engine(db_url, pool_pre_ping=True)
        init_warehouse_schema(db_url)
        self.inspector = DataQualityInspector()
        self.prior_max_energy: Dict[str, float] = {}

    def write_batch(self, batch_df: DataFrame, epoch_id: int = 0) -> Optional[DataQualityReport]:
        """Audits a streaming parsed_stream micro-batch and inserts a dq_audit_log entry."""
        rows = batch_df.collect()
        if not rows:
            return None

        records: List[Dict[str, Any]] = [
            r.asDict(recursive=True)
            for r in rows
            if r["device_id"] != "__probe__"
        ]
        if not records:
            return None

        df_raw = self.inspector.flatten_mongo_records(records)
        _, report = self.inspector.inspect_and_cleanse(
            df_raw, prior_max_energy=self.prior_max_energy
        )

        now_utc = datetime.now(timezone.utc)
        if not df_raw.empty and "timestamp" in df_raw.columns and df_raw["timestamp"].notna().any():
            start_time = df_raw["timestamp"].min().to_pydatetime()
            end_time = df_raw["timestamp"].max().to_pydatetime()
            if start_time.tzinfo is None:
                start_time = start_time.replace(tzinfo=timezone.utc)
            if end_time.tzinfo is None:
                end_time = end_time.replace(tzinfo=timezone.utc)
        else:
            start_time = now_utc - timedelta(seconds=30)
            end_time = now_utc

        with self.engine.begin() as conn:
            conn.execute(
                dq_audit_log_table.insert().values(
                    batch_time=now_utc,
                    start_time=start_time,
                    end_time=end_time,
                    total_records_ingested=report.total_records,
                    out_of_range_count=report.out_of_range_count,
                    missing_null_count=report.missing_null_count,
                    duplicate_count=report.duplicate_count,
                    energy_drop_count=report.energy_drop_count,
                    clean_records_count=report.clean_records_count,
                    imputed_records_count=report.imputed_records_count,
                    quarantined_records_count=report.quarantined_records_count,
                    details=json.dumps({
                        "source": "streaming_30s",
                        "epoch_id": epoch_id,
                        **report.to_dict(),
                    }),
                )
            )

        print(
            f"🛡️ [Streaming DQ Audit Batch {epoch_id}] Ingested={report.total_records} | "
            f"Clean={report.clean_records_count} | "
            f"Dirty [OOR={report.out_of_range_count}, Missing={report.missing_null_count}, "
            f"Dup={report.duplicate_count}, EnergyDrop={report.energy_drop_count}]"
        )
        return report

    def as_foreach_batch_sink(self) -> Callable[[DataFrame, int], None]:
        """Returns a callable for Spark foreachBatch(sink_func)."""
        def sink(batch_df: DataFrame, epoch_id: int) -> None:
            self.write_batch(batch_df, epoch_id)
        return sink
