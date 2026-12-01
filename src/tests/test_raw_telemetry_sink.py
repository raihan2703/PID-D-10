import json
from unittest.mock import MagicMock
import pytest
from src.storage.raw_sink import RawTelemetrySink

@pytest.fixture
def mock_store():
    store = MagicMock()
    store.insert_batch.return_value = 0
    return store

@pytest.fixture
def mock_consumer():
    return MagicMock()

def test_sink_buffers_and_flushes_on_batch_size(mock_store, mock_consumer):
    sink = RawTelemetrySink(
        kafka_consumer=mock_consumer,
        mongo_store=mock_store,
        batch_size=3,
        flush_interval_sec=60.0
    )
    
    payloads = [
        {"device_id": "MTR-F01", "timestamp": "2026-11-20T10:00:00Z", "data": {}},
        {"device_id": "HVAC-F01", "timestamp": "2026-11-20T10:00:00Z", "data": {}},
        {"device_id": "OCC-F01", "timestamp": "2026-11-20T10:00:00Z", "data": {}}
    ]
    
    # Send first 2 messages -> buffer not full yet
    sink.process_record(json.dumps(payloads[0]).encode("utf-8"))
    sink.process_record(json.dumps(payloads[1]).encode("utf-8"))
    assert len(sink._buffer) == 2
    mock_store.insert_batch.assert_not_called()
    
    # Send 3rd message -> triggers flush
    mock_store.insert_batch.return_value = 3
    sink.process_record(json.dumps(payloads[2]).encode("utf-8"))
    
    assert len(sink._buffer) == 0
    mock_store.insert_batch.assert_called_once()
    args, kwargs = mock_store.insert_batch.call_args
    assert len(args[0]) == 3
    assert sink.total_records_inserted == 3
    assert sink.batches_inserted == 1

def test_sink_flushes_on_timeout(mock_store, mock_consumer):
    sink = RawTelemetrySink(
        kafka_consumer=mock_consumer,
        mongo_store=mock_store,
        batch_size=100,
        flush_interval_sec=0.1
    )
    
    payload = {"device_id": "MTR-F01", "timestamp": "2026-11-20T10:00:00Z", "data": {}}
    sink.process_record(json.dumps(payload).encode("utf-8"))
    assert len(sink._buffer) == 1
    
    # Force check flush with timestamp past flush_interval_sec
    mock_store.insert_batch.return_value = 1
    sink.check_flush(force=True)
    
    assert len(sink._buffer) == 0
    mock_store.insert_batch.assert_called_once()
    assert sink.total_records_inserted == 1

def test_sink_handles_malformed_messages_gracefully(mock_store, mock_consumer):
    sink = RawTelemetrySink(
        kafka_consumer=mock_consumer,
        mongo_store=mock_store,
        batch_size=10,
        flush_interval_sec=60.0
    )
    
    sink.process_record(b"bad-non-json-message")
    assert len(sink._buffer) == 0
    assert sink.errors_count == 1
    mock_store.insert_batch.assert_not_called()

def test_sink_handles_mongo_insertion_error_gracefully(mock_store, mock_consumer):
    mock_store.insert_batch.side_effect = RuntimeError("Mongo connection dropped")
    sink = RawTelemetrySink(
        kafka_consumer=mock_consumer,
        mongo_store=mock_store,
        batch_size=1,
        flush_interval_sec=60.0
    )
    
    payload = {"device_id": "MTR-F01", "timestamp": "2026-11-20T10:00:00Z", "data": {}}
    sink.process_record(json.dumps(payload).encode("utf-8"))
    
    assert sink.errors_count == 1
    # Buffer should not crash
