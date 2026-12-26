import logging
import certifi
from motor.motor_asyncio import AsyncIOMotorClient
from app.core.config import settings

logger = logging.getLogger(__name__)


class Database:
    client: AsyncIOMotorClient = None
    db = None

    def connect(self):
        self.client = AsyncIOMotorClient(
            settings.MONGO_URI,
            tlsCAFile=certifi.where(),
            serverSelectionTimeoutMS=5000,
        )
        self.db = self.client[settings.MONGO_DB_NAME]
        logger.info("Connected to MongoDB")

    def close(self):
        if self.client:
            self.client.close()
            self.client = None
            self.db = None
            logger.info("Disconnected from MongoDB")


db = Database()


async def get_db():
    return db.db


async def ensure_indexes(database) -> None:
    """Create all required indexes idempotently (safe to run on every startup)."""
    # Projects
    await database.projects.create_index("name", unique=True)
    await database.projects.create_index("api_key_hash", unique=True, sparse=True)

    # Replace legacy non-sparse unique index on api_key with a sparse one so
    # migrating multiple docs to api_key_hash (unsetting api_key) won't collide on null.
    try:
        existing_indexes = await database.projects.index_information()
        legacy_idx = existing_indexes.get("api_key_1")
        if legacy_idx and not legacy_idx.get("sparse", False):
            await database.projects.drop_index("api_key_1")
            logger.info("Dropped legacy non-sparse index projects.api_key_1")
        await database.projects.create_index("api_key", unique=True, sparse=True)
    except Exception as exc:
        logger.warning("Could not ensure sparse projects.api_key index: %s", exc)

    # Buckets: isolate unique logical bucket names per project
    await database.buckets.create_index("project_id")
    await database.buckets.create_index(
        [("project_id", 1), ("name", 1)],
        unique=True,
    )

    # Files: lookup, aggregation, sorting, and idempotent upsert
    await database.files.create_index("project_id")
    await database.files.create_index([("project_id", 1), ("size", 1)])
    await database.files.create_index([("project_id", 1), ("created_at", -1)])
    try:
        await database.files.create_index(
            [("project_id", 1), ("bucket_name", 1), ("object_key", 1)],
            unique=True,
        )
    except Exception as exc:
        logger.warning(
            "Could not create unique index on files(project_id, bucket_name, object_key) "
            "(likely existing duplicate rows); creating non-unique index instead: %s",
            exc,
        )
        await database.files.create_index(
            [("project_id", 1), ("bucket_name", 1), ("object_key", 1)]
        )
