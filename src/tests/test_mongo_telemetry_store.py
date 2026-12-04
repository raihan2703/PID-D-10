import mongomock
import pytest
from src.storage.mongo import MongoTelemetryStore

@pytest.fixture
def mock_mongo_client():
    return mongomock.MongoClient()

@pytest.fixture
def store(mock_mongo_client):
    return MongoTelemetryStore(
        mongo_uri="mongodb://localhost:27017",
        db_name="test_smart_building",
        collection_name="raw_telemetry",
        client=mock_mongo_client
    )

def test_store_creates_required_indexes(store):
    store.setup_indexes()
    indexes = store.collection.index_information()
    
    # Check index on timestamp, device_id, location_id
    index_keys = [tuple(info["key"]) for info in indexes.values()]
    assert any(("timestamp", 1) in keys or ("timestamp", -1) in keys for keys in index_keys)
    assert any(("device_id", 1) in keys for keys in index_keys)
    assert any(("location_id", 1) in keys for keys in index_keys)

def test_insert_batch_stores_payload_faithfully(store):
    records = [
        {
            "device_id": "MTR-F01",
            "device_type": "smart_meter",
            "location_id": "FLOOR-01",
            "timestamp": "2026-11-20T10:00:00Z",
            "data": {"power_kw": 42.5, "energy_kwh": 10000.0, "voltage_v": 220.0}
        },
        {
            "device_id": "HVAC-F01",
            "device_type": "hvac",
            "location_id": "FLOOR-01",
            "timestamp": "2026-11-20T10:00:00Z",
            "data": {"setpoint_c": 22.0, "supply_temp_c": 20.0, "status": "ON"}
        }
    ]
    inserted_count = store.insert_batch(records)
    assert inserted_count == 2
    assert store.collection.count_documents({}) == 2

    doc = store.collection.find_one({"device_id": "MTR-F01"})
    assert doc is not None
    assert doc["device_type"] == "smart_meter"
    assert doc["data"]["power_kw"] == 42.5
    assert "_ingested_at" in doc

def test_query_telemetry_by_floor_and_timerange(store):
    records = [
        {
            "device_id": "MTR-F01",
            "device_type": "smart_meter",
            "location_id": "FLOOR-01",
            "timestamp": "2026-11-20T08:00:00Z",
            "data": {"power_kw": 20.0}
        },
        {
            "device_id": "MTR-F01",
            "device_type": "smart_meter",
            "location_id": "FLOOR-01",
            "timestamp": "2026-11-20T10:00:00Z",
            "data": {"power_kw": 50.0}
        },
        {
            "device_id": "MTR-F02",
            "device_type": "smart_meter",
            "location_id": "FLOOR-02",
            "timestamp": "2026-11-20T10:00:00Z",
            "data": {"power_kw": 45.0}
        }
    ]
    store.insert_batch(records)

    # Filter FLOOR-01 between 09:00 and 11:00
    results = store.query_telemetry(
        location_id="FLOOR-01",
        start_time="2026-11-20T09:00:00Z",
        end_time="2026-11-20T11:00:00Z"
    )
    assert len(results) == 1
    assert results[0]["timestamp"] == "2026-11-20T10:00:00Z"
    assert results[0]["data"]["power_kw"] == 50.0
