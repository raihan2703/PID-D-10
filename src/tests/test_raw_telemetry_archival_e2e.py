import json
import mongomock
from unittest.mock import MagicMock
import pytest
from src.storage.mongo import MongoTelemetryStore
from src.storage.raw_sink import RawTelemetrySink

def test_raw_telemetry_archival_e2e_flow():
    """
    End-to-end test for Ticket 02:
    Simulates Kafka message stream arriving at raw_sink -> batch insert into MongoDB -> query verification.
    """
    # 1. Setup MongoTelemetryStore with mongomock
    mock_mongo = mongomock.MongoClient()
    mongo_store = MongoTelemetryStore(
        mongo_uri="mongodb://localhost:27017",
        db_name="smart_building_test",
        collection_name="raw_telemetry",
        client=mock_mongo
    )
    mongo_store.setup_indexes()

    # 2. Setup RawTelemetrySink with batch size 5
    sink = RawTelemetrySink(
        kafka_consumer=MagicMock(),
        mongo_store=mongo_store,
        batch_size=5,
        flush_interval_sec=1.0
    )

    # 3. Stream 12 telemetry messages (spanning 3 floors)
    sample_messages = []
    for i in range(12):
        floor_num = (i % 3) + 1
        dev_id = f"MTR-F{floor_num:02d}"
        payload = {
            "device_id": dev_id,
            "device_type": "smart_meter",
            "location_id": f"FLOOR-{floor_num:02d}",
            "timestamp": f"2026-11-20T10:{i:02d}:00Z",
            "data": {
                "power_kw": 40.0 + i,
                "energy_kwh": 10000.0 + (i * 0.5),
                "voltage_v": 220.0
            }
        }
        sample_messages.append(payload)
        sink.process_record(json.dumps(payload).encode("utf-8"))

    # Force final flush for remaining messages in buffer
    sink.flush_buffer()

    # 4. Verify MongoDB collection counts
    assert mongo_store.collection.count_documents({}) == 12
    assert sink.total_records_inserted == 12
    assert sink.batches_inserted == 3  # 5 + 5 + 2 = 3 batches
    assert sink.errors_count == 0

    # 5. Acceptance criteria verification: Query per floor and time range
    floor_1_readings = mongo_store.query_telemetry(
        location_id="FLOOR-01",
        start_time="2026-11-20T10:00:00Z",
        end_time="2026-11-20T10:05:00Z"
    )
    # FLOOR-01 appears at i=0, 3, 6, 9. Between 10:00 and 10:05: i=0 and i=3.
    assert len(floor_1_readings) == 2
    assert floor_1_readings[0]["timestamp"] == "2026-11-20T10:00:00Z"
    assert floor_1_readings[1]["timestamp"] == "2026-11-20T10:03:00Z"
    assert floor_1_readings[0]["data"]["power_kw"] == 40.0

    # 6. Verify payload preserved completely without modification
    doc = floor_1_readings[0]
    assert doc["device_id"] == "MTR-F01"
    assert doc["device_type"] == "smart_meter"
    assert doc["location_id"] == "FLOOR-01"
    assert doc["data"]["energy_kwh"] == 10000.0
    assert "_ingested_at" in doc
