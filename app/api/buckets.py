import asyncio
import logging
import re
import uuid

from fastapi import APIRouter, Depends, HTTPException
from minio.error import S3Error
from pymongo.errors import DuplicateKeyError

from app.core.database import get_db
from app.core.security import get_current_project, verify_admin
from app.models.project import Bucket, BucketCreate, BucketRead, Project
from app.services.storage import storage_service

logger = logging.getLogger(__name__)
router = APIRouter()

_BUCKET_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9-]{1,38}[a-z0-9]$")


def _validate_bucket_name(name: str) -> str:
    cleaned = name.strip()
    if not _BUCKET_NAME_RE.match(cleaned.lower()):
        raise HTTPException(
            status_code=400,
            detail="Invalid bucket name. Use 3-40 lowercase letters, numbers, or hyphens.",
        )
    return cleaned


@router.post("/buckets", response_model=BucketRead)
async def create_bucket(
    bucket: BucketCreate,
    project: Project = Depends(get_current_project),
    db=Depends(get_db),
):
    validated_name = _validate_bucket_name(bucket.name)
    existing = await db.buckets.find_one({"name": validated_name, "project_id": str(project.id)})
    if existing:
        raise HTTPException(status_code=400, detail="Bucket name already exists for this project")

    physical_name = f"{str(project.id)}-{validated_name.lower()}-{str(uuid.uuid4())[:8]}"

    try:
        await asyncio.to_thread(
            storage_service.ensure_bucket_provisioned,
            physical_name,
            bucket.is_public,
        )
    except Exception:
        logger.exception("Failed to create bucket %s in storage", physical_name)
        raise HTTPException(status_code=500, detail="Failed to create bucket in storage")

    new_bucket = Bucket(
        name=validated_name,
        physical_name=physical_name,
        project_id=str(project.id),
        is_public=bucket.is_public,
    )

    try:
        result = await db.buckets.insert_one(new_bucket.model_dump(by_alias=True, exclude={"id"}))
    except DuplicateKeyError:
        try:
            await asyncio.to_thread(storage_service.client.remove_bucket, physical_name)
        except Exception:
            logger.warning("Failed to remove duplicate bucket %s", physical_name)
        raise HTTPException(status_code=400, detail="Bucket name already exists for this project")

    created_bucket = await db.buckets.find_one({"_id": result.inserted_id})
    return created_bucket


@router.get("/buckets", response_model=list[BucketRead])
async def list_buckets(
    project: Project = Depends(get_current_project),
    db=Depends(get_db),
):
    return [doc async for doc in db.buckets.find({"project_id": str(project.id)})]


@router.delete("/buckets/{name}")
async def delete_bucket(
    name: str,
    project: Project = Depends(get_current_project),
    db=Depends(get_db),
):
    bucket_data = await db.buckets.find_one({"name": name, "project_id": str(project.id)})
    if not bucket_data:
        raise HTTPException(status_code=404, detail="Bucket not found")

    db_bucket = Bucket(**bucket_data)

    try:
        await asyncio.to_thread(storage_service.client.remove_bucket, bucket_name=db_bucket.physical_name)
    except S3Error as exc:
        if exc.code == "BucketNotEmpty":
            raise HTTPException(status_code=400, detail="Bucket is not empty. Please delete all files first.")
        if exc.code != "NoSuchBucket":
            logger.exception("Failed to delete bucket %s: %s", db_bucket.physical_name, exc.code)
            raise HTTPException(status_code=500, detail="Failed to delete bucket in storage")
    except Exception:
        logger.exception("Failed to delete bucket %s", db_bucket.physical_name)
        raise HTTPException(status_code=500, detail="Failed to delete bucket in storage")

    await db.buckets.delete_one({"_id": bucket_data["_id"]})
    return {"status": "deleted", "name": name}


@router.delete("/bucket_delete_root/{name}", dependencies=[Depends(verify_admin)])
async def delete_a_bucket(name: str):
    """Admin-only legacy root bucket delete endpoint."""
    try:
        await asyncio.to_thread(storage_service.client.remove_bucket, bucket_name=name)
    except S3Error as exc:
        if exc.code == "BucketNotEmpty":
            raise HTTPException(status_code=400, detail="Bucket is not empty. Please delete all files first.")
        if exc.code == "NoSuchBucket":
            raise HTTPException(status_code=404, detail="Bucket not found")
        logger.exception("Admin delete_a_bucket failed for %s: %s", name, exc.code)
        raise HTTPException(status_code=500, detail="Failed to delete bucket in storage")
    except Exception:
        logger.exception("Admin delete_a_bucket failed for %s", name)
        raise HTTPException(status_code=500, detail="Failed to delete bucket in storage")
    return {"status": "deleted", "name": name}


@router.put("/buckets/{name}", response_model=BucketRead)
async def update_bucket(
    name: str,
    bucket_update: BucketCreate,
    project: Project = Depends(get_current_project),
    db=Depends(get_db),
):
    bucket_data = await db.buckets.find_one({"name": name, "project_id": str(project.id)})
    if not bucket_data:
        raise HTTPException(status_code=404, detail="Bucket not found")

    new_name = _validate_bucket_name(bucket_update.name)
    if new_name != name:
        existing = await db.buckets.find_one({"name": new_name, "project_id": str(project.id)})
        if existing:
            raise HTTPException(status_code=400, detail="Bucket name already exists")

    await db.buckets.update_one(
        {"_id": bucket_data["_id"]},
        {"$set": {"name": new_name}},
    )

    updated_bucket = await db.buckets.find_one({"_id": bucket_data["_id"]})
    return updated_bucket
