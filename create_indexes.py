"""
Script to create database indexes for optimal performance.
Indexes are also ensured automatically at application startup.
"""
import asyncio
from app.core.database import db, ensure_indexes


async def create_indexes():
    print("Creating database indexes...")
    db.connect()
    try:
        await ensure_indexes(db.db)
        print("All indexes ensured successfully.")
    finally:
        db.close()


if __name__ == "__main__":
    asyncio.run(create_indexes())
