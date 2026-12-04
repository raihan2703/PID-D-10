from datetime import datetime, timezone
import logging
from typing import Any, Dict, List, Optional
import pymongo
from pymongo import ASCENDING, DESCENDING
from pymongo.collection import Collection
from pymongo.database import Database

logger = logging.getLogger(__name__)

class MongoTelemetryStore:
    """
    Manages archival and querying of raw IoT telemetry payloads in MongoDB.
    """
    def __init__(
        self,
        mongo_uri: str = "mongodb://localhost:27017",
        db_name: str = "smart_building",
        collection_name: str = "raw_telemetry",
        client: Optional[Any] = None
    ):
        self.mongo_uri = mongo_uri
        self.db_name = db_name
        self.collection_name = collection_name
        self._client = client
        self._db: Optional[Database] = None
        self._collection: Optional[Collection] = None

    @property
    def client(self) -> Any:
        if self._client is None:
            self._client = pymongo.MongoClient(self.mongo_uri)
        return self._client

    @property
    def db(self) -> Database:
        if self._db is None:
            self._db = self.client[self.db_name]
        return self._db

    @property
    def collection(self) -> Collection:
        if self._collection is None:
            self._collection = self.db[self.collection_name]
        return self._collection

    def setup_indexes(self) -> None:
        """
        Creates indexes on timestamp, device_id, location_id,
        and compound queries for fast analytical backfill and batch ETL queries.
        """
        try:
            self.collection.create_index([("timestamp", DESCENDING)])
            self.collection.create_index([("device_id", ASCENDING)])
            self.collection.create_index([("location_id", ASCENDING)])
            self.collection.create_index([("location_id", ASCENDING), ("timestamp", DESCENDING)])
            self.collection.create_index([("device_id", ASCENDING), ("timestamp", DESCENDING)])
            logger.info("MongoDB indexes successfully created on %s.%s", self.db_name, self.collection_name)
        except Exception as e:
            logger.warning("Error creating MongoDB indexes: %s", e)

    def insert_batch(self, records: List[Dict[str, Any]]) -> int:
        """
        Batch inserts raw telemetry envelopes into raw_telemetry collection.
        Enriches records with ingestion metadata without modifying raw contents.
        """
        if not records:
            return 0

        now_iso = datetime.now(timezone.utc).isoformat()
        docs: List[Dict[str, Any]] = []
        for r in records:
            doc = dict(r)
            if "_ingested_at" not in doc:
                doc["_ingested_at"] = now_iso
            docs.append(doc)

        result = self.collection.insert_many(docs, ordered=False)
        inserted_count = len(result.inserted_ids)
        logger.debug("Inserted batch of %d records into %s", inserted_count, self.collection_name)
        return inserted_count

    def query_telemetry(
        self,
        location_id: Optional[str] = None,
        device_id: Optional[str] = None,
        start_time: Optional[str] = None,
        end_time: Optional[str] = None,
        limit: int = 1000
    ) -> List[Dict[str, Any]]:
        """
        Queries raw telemetry records matching floor/device and time interval.
        """
        query: Dict[str, Any] = {}
        if location_id:
            query["location_id"] = location_id
        if device_id:
            query["device_id"] = device_id

        if start_time or end_time:
            time_filter: Dict[str, str] = {}
            if start_time:
                time_filter["$gte"] = start_time
            if end_time:
                time_filter["$lte"] = end_time
            query["timestamp"] = time_filter

        cursor = self.collection.find(query).sort("timestamp", ASCENDING).limit(limit)
        return list(cursor)

    def close(self) -> None:
        if self._client is not None:
            self._client.close()
