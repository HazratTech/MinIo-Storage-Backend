import asyncio
import logging
import math
import os
import re
import uuid
from datetime import datetime, timezone
from typing import Optional

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException
from minio.error import S3Error
from pymongo.errors import DuplicateKeyError

from app.core.config import settings
from app.core.database import get_db
from app.core.security import get_current_project
from app.models.file import File
from app.models.project import Bucket, Project
from app.schemas.models import (
    FileDeleteRequest,
    FileDeleteResponse,
    FileUrlRequest,
    FileUrlResponse,
    MultipartPartUrl,
    MultipartUploadAbortRequest,
    MultipartUploadAbortResponse,
    MultipartUploadCompleteRequest,
    MultipartUploadInitRequest,
    MultipartUploadInitResponse,
    UploadCompleteRequest,
    UploadCompleteResponse,
    UploadInitRequest,
    UploadInitResponse,
)
from app.services.storage import storage_service
from app.worker import optimize_image, sanitize_document, transcode_video

logger = logging.getLogger(__name__)

MIN_MULTIPART_SIZE = 5 * 1024 * 1024   # 5 MB (S3/MinIO minimum)
MAX_MULTIPART_SIZE = 64 * 1024 * 1024  # 64 MB (stays under Cloudflare's 100 MB limit)
MAX_MULTIPART_PARTS = 10000            # S3 maximum parts per upload

_BUCKET_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9-]{1,38}[a-z0-9]$")
_FOLDER_SEGMENT_RE = re.compile(r"^[A-Za-z0-9._-]+$")
_UNSAFE_FILENAME_CHARS_RE = re.compile(r"[^A-Za-z0-9._-]+")


def _sanitize_filename(filename: str) -> str:
    if not filename:
        raise HTTPException(status_code=400, detail="filename is required")
    base = os.path.basename(filename.replace("\\", "/")).strip()
    cleaned = _UNSAFE_FILENAME_CHARS_RE.sub("", base).strip(".")
    if not cleaned:
        raise HTTPException(status_code=400, detail="Invalid filename")
    return cleaned


def _validate_bucket_name(bucket_name: str) -> str:
    if not bucket_name or not bucket_name.strip():
        raise HTTPException(status_code=400, detail="Bucket name is required")
    normalized = bucket_name.strip().lower()
    if not _BUCKET_NAME_RE.match(normalized):
        raise HTTPException(
            status_code=400,
            detail="Invalid bucket name. Use 3-40 lowercase letters, numbers, or hyphens.",
        )
    return bucket_name.strip()


def _sanitize_folder(folder: Optional[str]) -> Optional[str]:
    if folder is None:
        return None
    cleaned = folder.strip().strip("/")
    if not cleaned:
        return None
    if "\x00" in cleaned or "\\" in cleaned:
        raise HTTPException(status_code=400, detail="Invalid folder path")
    segments = [seg for seg in cleaned.split("/") if seg]
    for seg in segments:
        if seg in {".", ".."} or not _FOLDER_SEGMENT_RE.match(seg):
            raise HTTPException(status_code=400, detail="Invalid folder path")
    return "/".join(segments)


def _validate_object_key(object_key: str) -> str:
    if not object_key or not object_key.strip():
        raise HTTPException(status_code=400, detail="object_key is required")
    if object_key.startswith("/") or "\x00" in object_key or "\\" in object_key:
        raise HTTPException(status_code=400, detail="Invalid object_key")
    segments = object_key.split("/")
    if any(seg in {"", ".", ".."} for seg in segments):
        raise HTTPException(status_code=400, detail="Invalid object_key")
    return object_key


def _build_object_key(
    filename: str,
    folder: Optional[str] = None,
    preserve_filename: bool = False,
) -> str:
    clean_folder = _sanitize_folder(folder)
    if preserve_filename:
        safe_filename = _sanitize_filename(filename)
        if clean_folder:
            return f"{clean_folder}/{safe_filename}"
        return safe_filename

    now = datetime.now(timezone.utc)
    year = now.strftime("%Y")
    month = now.strftime("%m")
    safe_name = os.path.basename(filename.replace("\\", "/"))
    ext = os.path.splitext(safe_name)[1] or ""
    if len(ext) > 16 or not re.match(r"^\.?[A-Za-z0-9_-]*$", ext):
        ext = ""
    file_uuid = str(uuid.uuid4())
    object_key = f"uploads/{year}/{month}/{file_uuid}{ext}"
    if clean_folder:
        object_key = f"{clean_folder}/{object_key}"
    return object_key


async def get_existing_bucket(db, project_id: str, bucket_name: str) -> dict:
    if not bucket_name:
        raise HTTPException(status_code=400, detail="Bucket name is required")
    bucket_data = await db.buckets.find_one({"name": bucket_name, "project_id": project_id})
    if not bucket_data:
        raise HTTPException(status_code=404, detail="Bucket not found")
    return bucket_data


async def get_or_create_bucket(db, project_id: str, bucket_name: str) -> dict:
    if not bucket_name:
        raise HTTPException(status_code=400, detail="Bucket name is required")

    bucket_data = await db.buckets.find_one({"name": bucket_name, "project_id": project_id})
    if bucket_data:
        return bucket_data

    validated_name = _validate_bucket_name(bucket_name)
    physical_name = f"{project_id}-{validated_name.lower()}-{str(uuid.uuid4())[:8]}"

    try:
        await asyncio.to_thread(storage_service.ensure_bucket_provisioned, physical_name, True)
    except Exception:
        logger.exception("Failed to provision bucket %s for project %s", physical_name, project_id)
        raise HTTPException(status_code=500, detail="Failed to create bucket in storage")

    new_bucket = Bucket(
        name=validated_name,
        physical_name=physical_name,
        project_id=project_id,
        is_public=True,
    )
    try:
        result = await db.buckets.insert_one(new_bucket.model_dump(by_alias=True, exclude={"id"}))
        return await db.buckets.find_one({"_id": result.inserted_id})
    except DuplicateKeyError:
        # Another concurrent request created the logical bucket; clean up our unused physical bucket.
        try:
            await asyncio.to_thread(storage_service.client.remove_bucket, physical_name)
        except Exception:
            logger.warning("Failed to remove race-condition bucket %s", physical_name)
        existing = await db.buckets.find_one({"name": validated_name, "project_id": project_id})
        if existing:
            return existing
        raise HTTPException(status_code=500, detail="Failed to resolve bucket")


async def _upsert_file_record(
    db,
    project_id: str,
    bucket_name: str,
    object_key: str,
    file_size: int,
    file_type: str,
) -> str:
    """Insert or update file metadata idempotently so retries never create duplicate DB rows."""
    now = datetime.now(timezone.utc)
    filter_doc = {
        "project_id": project_id,
        "bucket_name": bucket_name,
        "object_key": object_key,
    }
    await db.files.update_one(
        filter_doc,
        {
            "$set": {
                "size": file_size,
                "content_type": file_type,
            },
            "$setOnInsert": {
                "project_id": project_id,
                "bucket_name": bucket_name,
                "object_key": object_key,
                "created_at": now,
                "status": "pending",
                "scan_result": None,
                "optimized_version": None,
            },
        },
        upsert=True,
    )
    doc = await db.files.find_one(filter_doc, {"_id": 1})
    return str(doc["_id"])


def _schedule_processing(
    background_tasks: BackgroundTasks,
    optimize: bool,
    file_type: str,
    physical_bucket: str,
    object_key: str,
    file_id: str,
) -> None:
    if not optimize:
        return
    try:
        if file_type.startswith("image/"):
            background_tasks.add_task(
                optimize_image,
                bucket_name=physical_bucket,
                object_key=object_key,
                file_id=file_id,
            )
        elif file_type.startswith("video/"):
            background_tasks.add_task(
                transcode_video,
                bucket_name=physical_bucket,
                object_key=object_key,
                file_id=file_id,
            )
        elif file_type == "application/pdf":
            background_tasks.add_task(
                sanitize_document,
                bucket_name=physical_bucket,
                object_key=object_key,
                file_id=file_id,
            )
    except Exception:
        logger.exception("Failed to schedule background task for %s/%s", physical_bucket, object_key)


router = APIRouter(dependencies=[Depends(get_current_project)])


@router.post("/upload/init", response_model=UploadInitResponse)
async def init_upload(
    request: UploadInitRequest,
    project: Project = Depends(get_current_project),
    db=Depends(get_db),
):
    bucket_data = await get_or_create_bucket(db, str(project.id), request.bucket)
    db_bucket = Bucket(**bucket_data)

    object_key = _build_object_key(
        request.filename,
        request.folder,
        preserve_filename=request.preserve_filename,
    )

    try:
        upload_url = await asyncio.to_thread(
            storage_service.generate_presigned_url,
            bucket_name=db_bucket.physical_name,
            object_name=object_key,
            method="PUT",
        )
    except Exception:
        logger.exception("Failed to generate presigned PUT URL for %s/%s", db_bucket.physical_name, object_key)
        raise HTTPException(status_code=500, detail="Failed to initialize upload")

    final_url = f"https://{settings.MINIO_ENDPOINT}/{db_bucket.physical_name}/{object_key}"

    return UploadInitResponse(
        upload_url=upload_url,
        object_key=object_key,
        final_url=final_url,
        expires_in=settings.PRESIGNED_EXPIRY,
    )


@router.post("/upload/complete", response_model=UploadCompleteResponse)
async def complete_upload(
    request: UploadCompleteRequest,
    background_tasks: BackgroundTasks,
    project: Project = Depends(get_current_project),
    db=Depends(get_db),
):
    _validate_object_key(request.object_key)
    bucket_data = await get_existing_bucket(db, str(project.id), request.bucket)
    db_bucket = Bucket(**bucket_data)

    file_size = request.file_size
    try:
        stat_result = await asyncio.to_thread(
            storage_service.get_object_stats,
            bucket_name=db_bucket.physical_name,
            object_name=request.object_key,
        )
        file_size = stat_result.size
    except Exception as exc:
        logger.warning(
            "Could not stat object %s/%s (using client-provided size): %s",
            db_bucket.physical_name,
            request.object_key,
            exc,
        )

    file_id = await _upsert_file_record(
        db=db,
        project_id=str(project.id),
        bucket_name=request.bucket,
        object_key=request.object_key,
        file_size=file_size,
        file_type=request.file_type,
    )

    _schedule_processing(
        background_tasks=background_tasks,
        optimize=request.optimize,
        file_type=request.file_type,
        physical_bucket=db_bucket.physical_name,
        object_key=request.object_key,
        file_id=file_id,
    )

    final_url = f"https://{settings.MINIO_ENDPOINT}/{db_bucket.physical_name}/{request.object_key}"

    return UploadCompleteResponse(
        object_key=request.object_key,
        final_url=final_url,
        mime=request.file_type,
        size=file_size,
    )


@router.post("/upload/multipart/init", response_model=MultipartUploadInitResponse)
async def init_multipart_upload(
    request: MultipartUploadInitRequest,
    project: Project = Depends(get_current_project),
    db=Depends(get_db),
):
    part_size = max(MIN_MULTIPART_SIZE, min(MAX_MULTIPART_SIZE, request.part_size))
    num_parts = math.ceil(request.file_size / part_size)
    if num_parts > MAX_MULTIPART_PARTS:
        raise HTTPException(
            status_code=400,
            detail=f"File requires {num_parts} parts, exceeding the S3 limit of {MAX_MULTIPART_PARTS}. Increase part_size.",
        )

    bucket_data = await get_or_create_bucket(db, str(project.id), request.bucket)
    db_bucket = Bucket(**bucket_data)

    object_key = _build_object_key(
        request.filename,
        request.folder,
        preserve_filename=request.preserve_filename,
    )
    content_disposition = None
    if request.preserve_filename:
        safe_filename = _sanitize_filename(request.filename)
        content_disposition = f'attachment; filename="{safe_filename}"'
    expires_in = 3600

    try:
        upload_id = await asyncio.to_thread(
            storage_service.create_multipart_upload,
            bucket_name=db_bucket.physical_name,
            object_name=object_key,
            content_type=request.file_type,
            content_disposition=content_disposition,
        )
        parts = [
            MultipartPartUrl(
                part_number=part_num,
                upload_url=await asyncio.to_thread(
                    storage_service.generate_presigned_part_url,
                    bucket_name=db_bucket.physical_name,
                    object_name=object_key,
                    upload_id=upload_id,
                    part_number=part_num,
                    expires_in=expires_in,
                ),
            )
            for part_num in range(1, num_parts + 1)
        ]
    except S3Error as exc:
        logger.exception("S3 error initializing multipart upload for %s/%s: %s", db_bucket.physical_name, object_key, exc.code)
        raise HTTPException(status_code=500, detail="Failed to initialize multipart upload")
    except Exception:
        logger.exception("Failed to initialize multipart upload for %s/%s", db_bucket.physical_name, object_key)
        raise HTTPException(status_code=500, detail="Failed to initialize multipart upload")

    final_url = f"https://{settings.MINIO_ENDPOINT}/{db_bucket.physical_name}/{object_key}"

    return MultipartUploadInitResponse(
        upload_id=upload_id,
        object_key=object_key,
        final_url=final_url,
        part_size=part_size,
        parts=parts,
        expires_in=expires_in,
    )


@router.post("/upload/multipart/complete", response_model=UploadCompleteResponse)
async def complete_multipart_upload(
    request: MultipartUploadCompleteRequest,
    background_tasks: BackgroundTasks,
    project: Project = Depends(get_current_project),
    db=Depends(get_db),
):
    if not request.upload_id:
        raise HTTPException(status_code=400, detail="upload_id is required")
    _validate_object_key(request.object_key)

    part_numbers = [p.part_number for p in request.parts]
    if len(part_numbers) != len(set(part_numbers)):
        raise HTTPException(status_code=400, detail="Duplicate part_number values in parts list")

    bucket_data = await get_existing_bucket(db, str(project.id), request.bucket)
    db_bucket = Bucket(**bucket_data)

    try:
        await asyncio.to_thread(
            storage_service.complete_multipart_upload,
            bucket_name=db_bucket.physical_name,
            object_name=request.object_key,
            upload_id=request.upload_id,
            parts=[p.model_dump() for p in request.parts],
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except S3Error as exc:
        logger.warning("S3 error completing multipart upload %s: %s", request.upload_id, exc.code)
        if exc.code in {"NoSuchUpload", "InvalidPart", "InvalidPartOrder", "EntityTooSmall"}:
            raise HTTPException(status_code=400, detail=f"Multipart upload error: {exc.code}")
        raise HTTPException(status_code=500, detail="Failed to complete multipart upload")
    except Exception:
        logger.exception("Failed to complete multipart upload for %s/%s", db_bucket.physical_name, request.object_key)
        raise HTTPException(status_code=500, detail="Failed to complete multipart upload")

    file_size = request.file_size
    try:
        stat_result = await asyncio.to_thread(
            storage_service.get_object_stats,
            bucket_name=db_bucket.physical_name,
            object_name=request.object_key,
        )
        file_size = stat_result.size
    except Exception as exc:
        logger.warning(
            "Could not stat completed multipart object %s/%s (using client-provided size): %s",
            db_bucket.physical_name,
            request.object_key,
            exc,
        )

    file_id = await _upsert_file_record(
        db=db,
        project_id=str(project.id),
        bucket_name=request.bucket,
        object_key=request.object_key,
        file_size=file_size,
        file_type=request.file_type,
    )

    _schedule_processing(
        background_tasks=background_tasks,
        optimize=request.optimize,
        file_type=request.file_type,
        physical_bucket=db_bucket.physical_name,
        object_key=request.object_key,
        file_id=file_id,
    )

    final_url = f"https://{settings.MINIO_ENDPOINT}/{db_bucket.physical_name}/{request.object_key}"

    return UploadCompleteResponse(
        object_key=request.object_key,
        final_url=final_url,
        mime=request.file_type,
        size=file_size,
    )


@router.post("/upload/multipart/abort", response_model=MultipartUploadAbortResponse)
async def abort_multipart_upload(
    request: MultipartUploadAbortRequest,
    project: Project = Depends(get_current_project),
    db=Depends(get_db),
):
    if not request.upload_id:
        raise HTTPException(status_code=400, detail="upload_id is required")
    _validate_object_key(request.object_key)

    bucket_data = await get_existing_bucket(db, str(project.id), request.bucket)
    db_bucket = Bucket(**bucket_data)

    try:
        await asyncio.to_thread(
            storage_service.abort_multipart_upload,
            bucket_name=db_bucket.physical_name,
            object_name=request.object_key,
            upload_id=request.upload_id,
        )
    except S3Error as exc:
        if exc.code == "NoSuchUpload":
            raise HTTPException(status_code=404, detail="Multipart upload not found")
        logger.exception("S3 error aborting multipart upload %s: %s", request.upload_id, exc.code)
        raise HTTPException(status_code=500, detail="Failed to abort multipart upload")
    except Exception:
        logger.exception("Failed to abort multipart upload for %s/%s", db_bucket.physical_name, request.object_key)
        raise HTTPException(status_code=500, detail="Failed to abort multipart upload")

    return MultipartUploadAbortResponse(status="aborted")


@router.delete("/file", response_model=FileDeleteResponse)
async def delete_file(
    request: FileDeleteRequest,
    project: Project = Depends(get_current_project),
    db=Depends(get_db),
):
    _validate_object_key(request.object_key)
    bucket_data = await get_existing_bucket(db, str(project.id), request.bucket)
    db_bucket = Bucket(**bucket_data)

    try:
        await asyncio.to_thread(
            storage_service.delete_object,
            bucket_name=db_bucket.physical_name,
            object_name=request.object_key,
        )
    except S3Error as exc:
        if exc.code not in {"NoSuchKey", "NoSuchObject"}:
            logger.exception("S3 error deleting %s/%s: %s", db_bucket.physical_name, request.object_key, exc.code)
            raise HTTPException(status_code=502, detail="Failed to delete file from storage")
    except Exception:
        logger.exception("Failed to delete %s/%s from storage", db_bucket.physical_name, request.object_key)
        raise HTTPException(status_code=502, detail="Failed to delete file from storage")

    await db.files.delete_one(
        {
            "project_id": str(project.id),
            "bucket_name": request.bucket,
            "object_key": request.object_key,
        }
    )

    return FileDeleteResponse(status="deleted")


@router.post("/file/url", response_model=FileUrlResponse)
async def get_file_url(
    request: FileUrlRequest,
    project: Project = Depends(get_current_project),
    db=Depends(get_db),
):
    """Generate a temporary presigned URL to access a file."""
    _validate_object_key(request.object_key)
    bucket_data = await get_existing_bucket(db, str(project.id), request.bucket)
    db_bucket = Bucket(**bucket_data)

    exists_status = await asyncio.to_thread(
        storage_service.check_object_exists_status,
        bucket_name=db_bucket.physical_name,
        object_name=request.object_key,
    )
    if exists_status is False:
        raise HTTPException(status_code=404, detail="File not found")
    if exists_status is None:
        # Storage denied stat_object; fall back to DB metadata record for this project & bucket.
        db_file = await db.files.find_one(
            {
                "project_id": str(project.id),
                "bucket_name": request.bucket,
                "object_key": request.object_key,
            },
            {"_id": 1},
        )
        if not db_file:
            raise HTTPException(status_code=404, detail="File not found")

    requested_expiry = request.expires_in if request.expires_in is not None else settings.PRESIGNED_EXPIRY
    clamped_expiry = max(1, min(604800, int(requested_expiry)))

    presigned_url = await asyncio.to_thread(
        storage_service.generate_presigned_url,
        bucket_name=db_bucket.physical_name,
        object_name=request.object_key,
        method="GET",
        expires_in=clamped_expiry,
    )

    return FileUrlResponse(
        url=presigned_url,
        expires_in=clamped_expiry,
    )
