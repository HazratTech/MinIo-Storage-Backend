import asyncio
import logging
import secrets
from datetime import datetime, timezone

from bson import ObjectId
from fastapi import APIRouter, Depends, HTTPException, Query
from pymongo.errors import DuplicateKeyError

from app.core.database import get_db
from app.core.security import hash_api_key, mask_api_key, verify_admin
from app.models.file import File
from app.models.project import Project, ProjectCreate, ProjectRead
from app.services.storage import storage_service

logger = logging.getLogger(__name__)
router = APIRouter(dependencies=[Depends(verify_admin)])

_GENERATED_SUFFIXES = ("_optimized.webp", "_transcoded.mp4")


def _parse_object_id(project_id: str) -> ObjectId:
    try:
        return ObjectId(project_id)
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid project ID")


def _remove_bucket_and_objects(physical_name: str) -> None:
    objects = list(storage_service.client.list_objects(physical_name, recursive=True))
    for obj in objects:
        storage_service.client.remove_object(physical_name, obj.object_name)
    storage_service.client.remove_bucket(physical_name)


def _list_bucket_objects(physical_name: str) -> list:
    return list(storage_service.client.list_objects(bucket_name=physical_name, recursive=True))


@router.post("/projects", response_model=ProjectRead)
async def create_project(project: ProjectCreate, db=Depends(get_db)):
    existing = await db.projects.find_one({"name": project.name})
    if existing:
        raise HTTPException(status_code=400, detail="Project name already exists")

    raw_api_key = secrets.token_urlsafe(32)
    api_key_hash = hash_api_key(raw_api_key)
    api_key_prefix = raw_api_key[:8]

    doc = {
        "name": project.name,
        "api_key_hash": api_key_hash,
        "api_key_prefix": api_key_prefix,
        "created_at": datetime.now(timezone.utc),
    }

    try:
        result = await db.projects.insert_one(doc)
        created_project = await db.projects.find_one({"_id": result.inserted_id})
        logger.info("Created project id=%s name=%s", result.inserted_id, project.name)
        # Return full plaintext API key once on creation
        created_project["api_key"] = raw_api_key
        return created_project
    except DuplicateKeyError:
        raise HTTPException(status_code=400, detail="Project name already exists")
    except Exception:
        logger.exception("Failed to create project name=%s", project.name)
        raise HTTPException(status_code=500, detail="Failed to create project")


@router.get("/projects", response_model=list[ProjectRead])
async def list_projects(db=Depends(get_db)):
    """Optimized project listing using aggregation pipeline (returns masked API keys)."""
    pipeline = [
        {
            "$lookup": {
                "from": "buckets",
                "let": {"project_id": {"$toString": "$_id"}},
                "pipeline": [
                    {"$match": {"$expr": {"$eq": ["$project_id", "$$project_id"]}}}
                ],
                "as": "buckets",
            }
        },
        {
            "$lookup": {
                "from": "files",
                "let": {"project_id": {"$toString": "$_id"}},
                "pipeline": [
                    {"$match": {"$expr": {"$eq": ["$project_id", "$$project_id"]}}},
                    {
                        "$group": {
                            "_id": None,
                            "count": {"$sum": 1},
                            "total_size": {"$sum": "$size"},
                        }
                    },
                ],
                "as": "file_stats",
            }
        },
        {
            "$project": {
                "_id": 1,
                "name": 1,
                "api_key": 1,
                "api_key_prefix": 1,
                "created_at": 1,
                "bucket_count": {"$size": "$buckets"},
                "file_count": {"$ifNull": [{"$arrayElemAt": ["$file_stats.count", 0]}, 0]},
                "total_size": {"$ifNull": [{"$arrayElemAt": ["$file_stats.total_size", 0]}, 0]},
            }
        },
    ]

    projects = []
    async for proj in db.projects.aggregate(pipeline):
        prefix = proj.get("api_key_prefix")
        if not prefix and proj.get("api_key"):
            prefix = proj["api_key"][:8]
        proj["api_key"] = mask_api_key(prefix or "")
        proj["api_key_prefix"] = prefix
        projects.append(proj)
    return projects


@router.delete("/projects/{project_id}")
async def delete_project(
    project_id: str,
    force: bool = Query(default=False, description="Delete DB records even if storage bucket deletion fails"),
    db=Depends(get_db),
):
    """Delete a project and all associated data (buckets, files, MinIO buckets)."""
    oid = _parse_object_id(project_id)
    project_data = await db.projects.find_one({"_id": oid})
    if not project_data:
        raise HTTPException(status_code=404, detail="Project not found")

    project = Project(**project_data)
    buckets = [b async for b in db.buckets.find({"project_id": project_id})]

    failed_buckets = []
    for bucket_data in buckets:
        physical_name = bucket_data["physical_name"]
        try:
            await asyncio.to_thread(_remove_bucket_and_objects, physical_name)
        except Exception:
            logger.exception("Failed to delete MinIO bucket %s for project %s", physical_name, project_id)
            failed_buckets.append(physical_name)

    if failed_buckets and not force:
        raise HTTPException(
            status_code=502,
            detail=f"Failed to delete {len(failed_buckets)} storage bucket(s); DB records preserved.",
        )

    await db.files.delete_many({"project_id": project_id})
    await db.buckets.delete_many({"project_id": project_id})
    await db.projects.delete_one({"_id": oid})

    return {
        "status": "deleted",
        "project_id": project_id,
        "project_name": project.name,
        "buckets_deleted": len(buckets) - len(failed_buckets),
        "failed_buckets": failed_buckets,
    }


@router.put("/projects/{project_id}/regenerate-key")
async def regenerate_api_key(
    project_id: str,
    db=Depends(get_db),
):
    """Regenerate API key for a project and return the new key once."""
    oid = _parse_object_id(project_id)
    project_data = await db.projects.find_one({"_id": oid}, {"_id": 1})
    if not project_data:
        raise HTTPException(status_code=404, detail="Project not found")

    new_api_key = secrets.token_urlsafe(32)
    await db.projects.update_one(
        {"_id": oid},
        {
            "$set": {
                "api_key_hash": hash_api_key(new_api_key),
                "api_key_prefix": new_api_key[:8],
            },
            "$unset": {"api_key": ""},
        },
    )
    logger.info("Regenerated API key for project id=%s", project_id)

    return {
        "status": "regenerated",
        "project_id": project_id,
        "new_api_key": new_api_key,
    }


@router.post("/projects/{project_id}/sync")
async def sync_project(
    project_id: str,
    db=Depends(get_db),
):
    """Sync MongoDB state with actual MinIO storage."""
    oid = _parse_object_id(project_id)
    project_data = await db.projects.find_one({"_id": oid}, {"_id": 1})
    if not project_data:
        raise HTTPException(status_code=404, detail="Project not found")

    buckets = [b async for b in db.buckets.find({"project_id": project_id})]

    stats = {
        "added": 0,
        "removed": 0,
        "updated": 0,
        "errors": [],
    }

    for bucket in buckets:
        physical_name = bucket["physical_name"]
        bucket_name = bucket["name"]

        try:
            exists = await asyncio.to_thread(storage_service.client.bucket_exists, bucket_name=physical_name)
            if not exists:
                logger.warning("Bucket %s missing in MinIO; removing DB metadata", physical_name)
                await db.buckets.delete_one({"_id": bucket["_id"]})
                await db.files.delete_many({"bucket_name": bucket_name, "project_id": project_id})
                stats.setdefault("buckets_deleted", 0)
                stats["buckets_deleted"] += 1
                continue

            minio_objects = await asyncio.to_thread(_list_bucket_objects, physical_name)
            minio_map = {
                obj.object_name: obj
                for obj in minio_objects
                if not obj.object_name.endswith(_GENERATED_SUFFIXES)
            }

            db_map = {}
            async for f in db.files.find({"project_id": project_id, "bucket_name": bucket_name}):
                db_map[f["object_key"]] = f

            for obj_key, obj in minio_map.items():
                if obj_key not in db_map:
                    new_file = File(
                        project_id=project_id,
                        bucket_name=bucket_name,
                        object_key=obj_key,
                        size=obj.size,
                        content_type="application/octet-stream",
                    )
                    await db.files.insert_one(new_file.model_dump(by_alias=True, exclude={"id"}))
                    stats["added"] += 1
                else:
                    db_file = db_map[obj_key]
                    if db_file["size"] != obj.size:
                        await db.files.update_one(
                            {"_id": db_file["_id"]},
                            {"$set": {"size": obj.size}},
                        )
                        stats["updated"] += 1

            for obj_key, db_file in db_map.items():
                if obj_key not in minio_map:
                    await db.files.delete_one({"_id": db_file["_id"]})
                    stats["removed"] += 1
        except Exception:
            logger.exception("Error syncing bucket %s for project %s", bucket_name, project_id)
            stats["errors"].append(f"Bucket {bucket_name}: sync failed")

    return {"status": "synced", "stats": stats}


@router.get("/projects/{project_id}/files", response_model=list[File])
async def list_project_files(
    project_id: str,
    limit: int = Query(default=100, ge=1, le=1000),
    skip: int = Query(default=0, ge=0),
    db=Depends(get_db),
):
    cursor = (
        db.files.find({"project_id": project_id})
        .sort("created_at", -1)
        .skip(skip)
        .limit(limit)
    )
    return [doc async for doc in cursor]
