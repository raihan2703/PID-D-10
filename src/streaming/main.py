import os
import socket
import sys
import time
import traceback
from typing import Any, List, Optional
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.alerts.baseline import BaselineRepository
from src.alerts.detector import AnomalyDetector
from src.alerts.sink import PostgresAlertSink
from src.streaming.dq_sink import StreamingDQSink
from src.streaming.postgres_sink import PostgresLiveSink
from src.streaming.schema import get_telemetry_schema
from src.streaming.validation import prepare_quarantine_for_kafka, split_clean_and_quarantine
from src.streaming.windowing import compute_windowed_aggregates, prepare_telemetry_stream


def wait_for_kafka(bootstrap_servers: str, timeout_sec: int = 60) -> bool:
    """Waits for Kafka broker port to be open and accepting TCP connections."""
    servers = [s.strip() for s in bootstrap_servers.split(",") if s.strip()]
    first_server = servers[0] if servers else "localhost:9092"
    if ":" in first_server:
        host, port_str = first_server.split(":")
        port = int(port_str)
    else:
        host, port = first_server, 9092

    print(f"⏳ Checking Kafka connectivity at {host}:{port}...")
    start_time = time.time()
    while time.time() - start_time < timeout_sec:
        try:
            with socket.create_connection((host, port), timeout=2):
                print(f"✅ Kafka is reachable at {host}:{port}")
                return True
        except (socket.timeout, ConnectionRefusedError, OSError):
            time.sleep(2)

    print(f"⚠️ Warning: Could not connect to Kafka at {host}:{port} after {timeout_sec}s", file=sys.stderr)
    return False


def ensure_kafka_topics(bootstrap_servers: str, topics: List[str], timeout_sec: int = 30) -> None:
    """Ensures Kafka topics exist before Spark streaming starts."""
    start_time = time.time()
    while time.time() - start_time < timeout_sec:
        try:
            from kafka import KafkaProducer  # type: ignore[import-untyped]
            producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                request_timeout_ms=5000,
                max_block_ms=5000,
            )
            probe_payload = b'{"device_id": "__probe__", "device_type": "probe", "location_id": "PROBE", "timestamp": "1970-01-01T00:00:00Z", "data": {}}'
            for t in topics:
                producer.send(t, probe_payload)
            producer.flush(timeout=5)
            producer.close()
            print(f"✅ Kafka topics verified/initialized: {topics}")
            return
        except Exception:
            time.sleep(2)
    print(f"⚠️ Warning: ensure_kafka_topics timed out: continuing anyway...", file=sys.stderr)


def build_spark_session(app_name: str = "SmartBuildingStreaming") -> SparkSession:
    """Builds and returns a SparkSession configured with the Kafka connector."""
    spark_version = os.environ.get("SPARK_VERSION", "3.5.1")
    kafka_pkg = os.environ.get(
        "SPARK_KAFKA_PACKAGE",
        f"org.apache.spark:spark-sql-kafka-0-10_2.12:{spark_version}",
    )
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "4"))
    )
    # Only attach jar packages if running with external jars enabled
    if os.environ.get("SPARK_LOAD_KAFKA_JAR", "true").lower() in ("true", "1", "yes"):
        builder = builder.config("spark.jars.packages", kafka_pkg)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def get_db_url() -> str:
    """Constructs the PostgreSQL connection URL from environment variables."""
    if "POSTGRES_DB_URL" in os.environ:
        return os.environ["POSTGRES_DB_URL"]

    pg_user = os.environ.get("POSTGRES_USER", "postgres")
    pg_password = os.environ.get("POSTGRES_PASSWORD", "postgres")
    pg_host = os.environ.get("POSTGRES_HOST", "localhost")
    pg_port = os.environ.get("POSTGRES_PORT", "5432")
    pg_db = os.environ.get("POSTGRES_DB", "smart_building_dwh")
    return f"postgresql+psycopg2://{pg_user}:{pg_password}@{pg_host}:{pg_port}/{pg_db}"


def get_mysql_url() -> str:
    """Constructs the MySQL connection URL from environment variables."""
    if "MYSQL_URL" in os.environ:
        return os.environ["MYSQL_URL"]

    user = os.environ.get("MYSQL_USER", "smart_user")
    password = os.environ.get("MYSQL_PASSWORD", "smart_password")
    host = os.environ.get("MYSQL_HOST", "localhost")
    port = os.environ.get("MYSQL_PORT", "3306")
    db = os.environ.get("MYSQL_DB", "smart_building_master")
    return f"mysql+pymysql://{user}:{password}@{host}:{port}/{db}"


class StreamingApplication:
    """
    Structured Streaming pipeline orchestrating:
    1. Kafka raw ingest (building-telemetry)
    2. Schema parsing and DQ validation
    3. Routing dirty records to Kafka (telemetry-quarantine)
    4. 1-minute and 15-minute sliding window aggregations
    5. Writing live aggregations to PostgreSQL (live_window_metrics)
    6. Signature Anomaly (|z| > 3) and Peak Demand (> 450 kW) detection to PostgreSQL (live_alerts)
    """

    def __init__(
        self,
        spark: SparkSession,
        kafka_bootstrap: str,
        input_topic: str = "building-telemetry",
        quarantine_topic: str = "telemetry-quarantine",
        db_url: Optional[str] = None,
        mysql_url: Optional[str] = None,
        checkpoint_dir: str = "/tmp/spark-checkpoints",
        trigger_interval: str = "5 seconds",
    ):
        self.spark = spark
        self.kafka_bootstrap = kafka_bootstrap
        self.input_topic = input_topic
        self.quarantine_topic = quarantine_topic
        self.checkpoint_dir = checkpoint_dir
        self.trigger_interval = trigger_interval

        # Ensure all checkpoint directories exist before streaming starts
        for d in ["quarantine", "live_metrics_1m", "live_metrics_15m", "dq_audit"]:
            os.makedirs(os.path.join(self.checkpoint_dir, d), exist_ok=True)

        self.db_url = db_url or get_db_url()
        self.mysql_url = mysql_url or get_mysql_url()

        self.postgres_sink = PostgresLiveSink(self.db_url)
        self.alert_sink = PostgresAlertSink(self.db_url)
        self.dq_sink = StreamingDQSink(self.db_url)

        self.baseline_repo = BaselineRepository(self.mysql_url)
        self.anomaly_detector = AnomalyDetector(
            baseline_repo=self.baseline_repo,
            z_threshold=float(os.environ.get("ANOMALY_Z_THRESHOLD", "3.0")),
            contract_limit_kw=float(os.environ.get("POWER_CONTRACT_LIMIT_KW", "450.0")),
        )

    def process_batch_pipeline(self, raw_df: DataFrame) -> dict:
        """
        Executes the logical transformation pipeline on a batch DataFrame (used in testing & micro-batch).
        Returns a dict containing 'clean_df', 'quarantine_df', 'agg_1m', 'agg_15m', 'alerts'.
        """
        schema = get_telemetry_schema()
        parsed_df = (
            raw_df.select(F.col("value").cast("string").alias("value"))
            .select(F.from_json(F.col("value"), schema).alias("payload"))
            .select("payload.*")
        )

        clean_df, quarantine_df = split_clean_and_quarantine(parsed_df)
        prepared_df = prepare_telemetry_stream(clean_df)

        agg_1m = compute_windowed_aggregates(
            prepared_df, window_duration="1 minute", slide_duration="30 seconds"
        )
        agg_15m = compute_windowed_aggregates(
            prepared_df, window_duration="15 minutes", slide_duration="1 minute"
        )

        agg_15m_records = [r.asDict() for r in agg_15m.collect()]
        alerts = self.anomaly_detector.detect_anomalies(agg_15m_records)

        return {
            "clean_df": clean_df,
            "quarantine_df": quarantine_df,
            "agg_1m": agg_1m,
            "agg_15m": agg_15m,
            "alerts": alerts,
        }

    def start_streaming(self) -> List[Any]:
        """Starts all streaming queries and returns the active query objects."""
        raw_stream = (
            self.spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", self.kafka_bootstrap)
            .option("subscribe", self.input_topic)
            .option("startingOffsets", "latest")
            .option("failOnDataLoss", "false")
            .load()
        )

        schema = get_telemetry_schema()
        parsed_stream = (
            raw_stream.select(F.col("value").cast("string").alias("value"))
            .select(F.from_json(F.col("value"), schema).alias("payload"))
            .select("payload.*")
        )

        clean_stream, quarantine_stream = split_clean_and_quarantine(parsed_stream)
        quarantine_kafka = prepare_quarantine_for_kafka(quarantine_stream)

        # 1. Quarantine stream -> Kafka topic telemetry-quarantine
        q_query = (
            quarantine_kafka.writeStream.format("kafka")
            .option("kafka.bootstrap.servers", self.kafka_bootstrap)
            .option("topic", self.quarantine_topic)
            .option("checkpointLocation", f"{self.checkpoint_dir}/quarantine")
            .trigger(processingTime=self.trigger_interval)
            .start()
        )

        # 2. Clean stream -> Windowed aggregates -> PostgreSQL live_window_metrics & live_alerts
        prepared_clean = prepare_telemetry_stream(clean_stream, watermark_delay="1 minute")

        raw_sink_1m = self.postgres_sink.as_foreach_batch_sink()

        def safe_sink_1m(batch_df: DataFrame, epoch_id: int) -> None:
            try:
                raw_sink_1m(batch_df, epoch_id)
            except Exception as e:
                print(f"⚠️ [Error in 1m micro-batch {epoch_id}]: {e}", file=sys.stderr)
                traceback.print_exc()

        agg_1m = compute_windowed_aggregates(
            prepared_clean, window_duration="1 minute", slide_duration="30 seconds"
        )
        query_1m = (
            agg_1m.writeStream.outputMode("update")
            .foreachBatch(safe_sink_1m)
            .option("checkpointLocation", f"{self.checkpoint_dir}/live_metrics_1m")
            .trigger(processingTime=self.trigger_interval)
            .start()
        )

        agg_15m = compute_windowed_aggregates(
            prepared_clean, window_duration="15 minutes", slide_duration="1 minute"
        )

        def sink_15m_with_alerts(batch_df: DataFrame, epoch_id: int) -> None:
            try:
                self.postgres_sink.write_batch(batch_df, epoch_id)
                alerts = self.anomaly_detector.evaluate_batch(batch_df, self.alert_sink)
                if alerts:
                    for a in alerts:
                        print(f"🚨 [Live Alert Detected] {a.get('alert_code')} on {a.get('location_id')}: {a.get('message')}")
            except Exception as e:
                print(f"⚠️ [Error in 15m micro-batch {epoch_id}]: {e}", file=sys.stderr)
                traceback.print_exc()

        query_15m = (
            agg_15m.writeStream.outputMode("update")
            .foreachBatch(sink_15m_with_alerts)
            .option("checkpointLocation", f"{self.checkpoint_dir}/live_metrics_15m")
            .trigger(processingTime=self.trigger_interval)
            .start()
        )

        # 3. Real-time DQ audit stream -> PostgreSQL dq_audit_log every 30s
        raw_dq_sink = self.dq_sink.as_foreach_batch_sink()

        def safe_dq_sink(batch_df: DataFrame, epoch_id: int) -> None:
            try:
                raw_dq_sink(batch_df, epoch_id)
            except Exception as e:
                print(f"⚠️ [Error in DQ audit batch {epoch_id}]: {e}", file=sys.stderr)
                traceback.print_exc()

        dq_interval = os.environ.get("DQ_AUDIT_INTERVAL", "30 seconds")
        dq_query = (
            parsed_stream.writeStream.outputMode("append")
            .foreachBatch(safe_dq_sink)
            .option("checkpointLocation", f"{self.checkpoint_dir}/dq_audit")
            .trigger(processingTime=dq_interval)
            .start()
        )

        return [q_query, query_1m, query_15m, dq_query]


def main() -> None:
    kafka_bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    input_topic = os.environ.get("KAFKA_INPUT_TOPIC", "building-telemetry")
    quarantine_topic = os.environ.get("KAFKA_QUARANTINE_TOPIC", "telemetry-quarantine")
    checkpoint_dir = os.environ.get("CHECKPOINT_DIR", "/tmp/spark-checkpoints")
    trigger_interval = os.environ.get("TRIGGER_INTERVAL", "5 seconds")

    # 1. Wait for Kafka connectivity and guarantee topics exist
    wait_for_kafka(kafka_bootstrap, timeout_sec=60)
    ensure_kafka_topics(kafka_bootstrap, [input_topic, quarantine_topic], timeout_sec=30)

    # 2. Build Spark Session
    print(f"Initializing Spark Session for {kafka_bootstrap}...")
    spark = build_spark_session()
    app = StreamingApplication(
        spark=spark,
        kafka_bootstrap=kafka_bootstrap,
        input_topic=input_topic,
        quarantine_topic=quarantine_topic,
        checkpoint_dir=checkpoint_dir,
        trigger_interval=trigger_interval,
    )

    print(f"Starting Spark Structured Streaming from Kafka: {kafka_bootstrap} [{input_topic}]")
    print(f"Quarantine output topic: {quarantine_topic}")
    print(f"PostgreSQL target live tables: live_window_metrics, live_alerts")
    print(f"Power contract threshold: {app.anomaly_detector.contract_limit_kw} kW")

    queries: List[Any] = []
    try:
        queries = app.start_streaming()
        print("🚀 Spark Structured Streaming started successfully! Awaiting micro-batches...")
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("Stopping streaming queries...")
    except Exception as e:
        print(f"❌ FATAL ERROR in Spark Streaming: {e}", file=sys.stderr)
        traceback.print_exc()
        for q in queries:
            try:
                exc = q.exception()
                if exc:
                    print(f"❌ Query failed with exception: {exc}", file=sys.stderr)
            except Exception:
                pass
        sys.exit(1)
    finally:
        for q in queries:
            try:
                q.stop()
            except Exception:
                pass
        spark.stop()


if __name__ == "__main__":
    main()
