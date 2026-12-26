import math
import os
import uuid
from datetime import datetime

from fastapi import APIRouter, Depends, HTTPException, BackgroundTasks
from minio.error import S3Error

from app.core.config import settings
from app.core.database import get_db
from app.core.security import get_current_project
from app.models.file import File
from app.models.project import Project, Bucket
from app.schemas.models import (
    UploadInitRequest, UploadInitResponse,
    UploadCompleteRequest, UploadCompleteResponse,
    MultipartUploadInitRequest, MultipartUploadInitResponse, MultipartPartUrl,
    MultipartUploadCompleteRequest,
    MultipartUploadAbortRequest, MultipartUploadAbortResponse,
    FileDeleteRequest, FileDeleteResponse,
    FileUrlRequest, FileUrlResponse
)
from app.services.storage import storage_service
from app.worker import optimize_image, transcode_video, sanitize_document

MIN_MULTIPART_SIZE = 5 * 1024 * 1024   # 5 MB (S3/MinIO minimum)
MAX_MULTIPART_SIZE = 64 * 1024 * 1024  # 64 MB (stays under Cloudflare's 100 MB limit)
MAX_MULTIPART_PARTS = 10000            # S3 maximum parts per upload


def _build_object_key(filename: str, folder: str | None = None) -> str:
    now = datetime.utcnow()
    year = now.strftime("%Y")
    month = now.strftime("%m")
    ext = os.path.splitext(filename)[1] or ""
    file_uuid = str(uuid.uuid4())
    object_key = f"uploads/{year}/{month}/{file_uuid}{ext}"
    if folder:
        object_key = f"{folder}/{object_key}"
    return object_key

async def get_or_create_bucket(db, project_id: str, bucket_name: str) -> dict:
    bucket_data = await db.buckets.find_one({"name": bucket_name, "project_id": project_id})
    if bucket_data:
        return bucket_data
    
    import json
    physical_name = f"{project_id}-{bucket_name.lower()}-{str(uuid.uuid4())[:8]}"
    try:
        if not storage_service.client.bucket_exists(bucket_name=physical_name):
            storage_service.client.make_bucket(bucket_name=physical_name)
            policy = {
                "Version": "2012-10-17",
                "Statement": [
                    {
                        "Effect": "Allow",
                        "Principal": {"AWS": "*"},
                        "Action": ["s3:GetObject"],
                        "Resource": [f"arn:aws:s3:::{physical_name}/*"]
                    }
                ]
            }
            storage_service.client.set_bucket_policy(bucket_name=physical_name, policy=json.dumps(policy))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to create bucket in storage: {str(e)}")

    new_bucket = Bucket(
        name=bucket_name,
        physical_name=physical_name,
        project_id=project_id
    )
    result = await db.buckets.insert_one(new_bucket.model_dump(by_alias=True, exclude={"id"}))
    return await db.buckets.find_one({"_id": result.inserted_id})

router = APIRouter(dependencies=[Depends(get_current_project)])


@router.post("/upload/init", response_model=UploadInitResponse)
async def init_upload(
    request: UploadInitRequest, 
    project: Project = Depends(get_current_project),
    db = Depends(get_db)
):
    # Validate Bucket
    if not request.bucket:
        raise HTTPException(status_code=400, detail="Bucket name is required")
    
    bucket_data = await get_or_create_bucket(db, str(project.id), request.bucket)
    
    db_bucket = Bucket(**bucket_data)

    # Generate object key: uploads/year/month/uuid.ext
    object_key = _build_object_key(request.filename, request.folder)

    # Generate presigned URL
    upload_url = storage_service.generate_presigned_url(
        bucket_name=db_bucket.physical_name,
        object_name=object_key,
        method="PUT"
    )
    
    # Construct final URL (public or CDN)
    final_url = f"https://{settings.MINIO_ENDPOINT}/{db_bucket.physical_name}/{object_key}"
    
    return UploadInitResponse(
        upload_url=upload_url,
        object_key=object_key,
        final_url=final_url,
        expires_in=settings.PRESIGNED_EXPIRY
    )

@router.post("/upload/complete", response_model=UploadCompleteResponse)
async def complete_upload(
    request: UploadCompleteRequest, 
    background_tasks: BackgroundTasks,
    project: Project = Depends(get_current_project),
    db = Depends(get_db)
):
    if not request.bucket:
        raise HTTPException(status_code=400, detail="Bucket name is required")

    bucket_data = await get_or_create_bucket(db, str(project.id), request.bucket)
    
    db_bucket = Bucket(**bucket_data)

    # Debug logging
    print(f"DEBUG: Checking for file in bucket: {db_bucket.physical_name}")
    print(f"DEBUG: Object key: {request.object_key}")

    # Try to verify object exists (optional - may fail due to permissions)
    file_size = request.file_size  # Use provided size as fallback
    try:
        stat_result = storage_service.get_object_stats(bucket_name=db_bucket.physical_name, object_name=request.object_key)
        file_size = stat_result.size
        print(f"DEBUG: File verified! Size: {stat_result.size}")
    except Exception as e:
        print(f"DEBUG: Could not verify file (using provided size): {str(e)}")
        # Continue anyway - file was uploaded successfully via presigned URL

    # Save File Metadata to DB
    new_file = File(
        project_id=str(project.id),
        bucket_name=request.bucket,
        object_key=request.object_key,
        size=file_size,
        content_type=request.file_type
    )
    new_file_doc = await db.files.insert_one(new_file.model_dump(by_alias=True, exclude={"id"}))
    file_id = str(new_file_doc.inserted_id)

    # Trigger Virus Scan (Async)
    try:
        # background_tasks.add_task(scan_file, bucket_name=db_bucket.physical_name, object_key=request.object_key, file_id=file_id)
        
        # Trigger Image Optimization if applicable
        if request.file_type.startswith("image/") and request.optimize:
            background_tasks.add_task(optimize_image, bucket_name=db_bucket.physical_name, object_key=request.object_key, file_id=file_id)
            
        # Trigger Video Transcoding if applicable
        elif request.file_type.startswith("video/"):
            background_tasks.add_task(transcode_video, bucket_name=db_bucket.physical_name, object_key=request.object_key, file_id=file_id)
            
        # Trigger Document Sanitization if applicable
        elif request.file_type == "application/pdf":
            background_tasks.add_task(sanitize_document, bucket_name=db_bucket.physical_name, object_key=request.object_key, file_id=file_id)
            
    except Exception as e:
        print(f"WARNING: Failed to trigger background tasks: {e}")

    final_url = f"https://{settings.MINIO_ENDPOINT}/{db_bucket.physical_name}/{request.object_key}"

    return UploadCompleteResponse(
        object_key=request.object_key,
        final_url=final_url,
        mime=request.file_type,
        size=file_size
    )


@router.post("/upload/multipart/init", response_model=MultipartUploadInitResponse)
async def init_multipart_upload(
    request: MultipartUploadInitRequest,
    project: Project = Depends(get_current_project),
    db = Depends(get_db)
):
    if not request.bucket:
        raise HTTPException(status_code=400, detail="Bucket name is required")

    part_size = max(MIN_MULTIPART_SIZE, min(MAX_MULTIPART_SIZE, request.part_size))
    num_parts = math.ceil(request.file_size / part_size)
    if num_parts > MAX_MULTIPART_PARTS:
        raise HTTPException(
            status_code=400,
            detail=f"File requires {num_parts} parts, exceeding the S3 limit of {MAX_MULTIPART_PARTS}. Increase part_size."
        )

    bucket_data = await get_or_create_bucket(db, str(project.id), request.bucket)
    db_bucket = Bucket(**bucket_data)

    object_key = _build_object_key(request.filename, request.folder)
    expires_in = 3600

    try:
        upload_id = storage_service.create_multipart_upload(
            bucket_name=db_bucket.physical_name,
            object_name=object_key,
            content_type=request.file_type,
        )
        parts = [
            MultipartPartUrl(
                part_number=part_num,
                upload_url=storage_service.generate_presigned_part_url(
                    bucket_name=db_bucket.physical_name,
                    object_name=object_key,
                    upload_id=upload_id,
                    part_number=part_num,
                    expires_in=expires_in,
                ),
            )
            for part_num in range(1, num_parts + 1)
        ]
    except S3Error as e:
        raise HTTPException(status_code=500, detail=f"Failed to initialize multipart upload: {e.message or str(e)}")
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to initialize multipart upload: {str(e)}")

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
    db = Depends(get_db)
):
    if not request.bucket:
        raise HTTPException(status_code=400, detail="Bucket name is required")
    if not request.upload_id:
        raise HTTPException(status_code=400, detail="upload_id is required")
    if not request.object_key:
        raise HTTPException(status_code=400, detail="object_key is required")

    part_numbers = [p.part_number for p in request.parts]
    if len(part_numbers) != len(set(part_numbers)):
        raise HTTPException(status_code=400, detail="Duplicate part_number values in parts list")

    bucket_data = await get_or_create_bucket(db, str(project.id), request.bucket)
    db_bucket = Bucket(**bucket_data)

    try:
        storage_service.complete_multipart_upload(
            bucket_name=db_bucket.physical_name,
            object_name=request.object_key,
            upload_id=request.upload_id,
            parts=[p.model_dump() for p in request.parts],
        )
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except S3Error as e:
        status_code = 400 if e.code in {"NoSuchUpload", "InvalidPart", "InvalidPartOrder", "EntityTooSmall"} else 500
        raise HTTPException(status_code=status_code, detail=f"Failed to complete multipart upload: {e.message or str(e)}")
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to complete multipart upload: {str(e)}")

    file_size = request.file_size
    try:
        stat_result = storage_service.get_object_stats(
            bucket_name=db_bucket.physical_name,
            object_name=request.object_key,
        )
        file_size = stat_result.size
    except Exception as e:
        print(f"DEBUG: Could not verify completed multipart file (using provided size): {str(e)}")

    new_file = File(
        project_id=str(project.id),
        bucket_name=request.bucket,
        object_key=request.object_key,
        size=file_size,
        content_type=request.file_type,
    )
    new_file_doc = await db.files.insert_one(new_file.model_dump(by_alias=True, exclude={"id"}))
    file_id = str(new_file_doc.inserted_id)

    if request.optimize:
        try:
            if request.file_type.startswith("image/"):
                background_tasks.add_task(optimize_image, bucket_name=db_bucket.physical_name, object_key=request.object_key, file_id=file_id)
            elif request.file_type.startswith("video/"):
                background_tasks.add_task(transcode_video, bucket_name=db_bucket.physical_name, object_key=request.object_key, file_id=file_id)
            elif request.file_type == "application/pdf":
                background_tasks.add_task(sanitize_document, bucket_name=db_bucket.physical_name, object_key=request.object_key, file_id=file_id)
        except Exception as e:
            print(f"WARNING: Failed to trigger background tasks: {e}")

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
    db = Depends(get_db)
):
    if not request.bucket:
        raise HTTPException(status_code=400, detail="Bucket name is required")
    if not request.upload_id:
        raise HTTPException(status_code=400, detail="upload_id is required")
    if not request.object_key:
        raise HTTPException(status_code=400, detail="object_key is required")

    bucket_data = await get_or_create_bucket(db, str(project.id), request.bucket)
    db_bucket = Bucket(**bucket_data)

    try:
        storage_service.abort_multipart_upload(
            bucket_name=db_bucket.physical_name,
            object_name=request.object_key,
            upload_id=request.upload_id,
        )
    except S3Error as e:
        status_code = 404 if e.code == "NoSuchUpload" else 500
        raise HTTPException(status_code=status_code, detail=f"Failed to abort multipart upload: {e.message or str(e)}")
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to abort multipart upload: {str(e)}")

    return MultipartUploadAbortResponse(status="aborted")

@router.delete("/file", response_model=FileDeleteResponse)
async def delete_file(
    request: FileDeleteRequest, 
    project: Project = Depends(get_current_project),
    db = Depends(get_db)
):
    if not request.bucket:
        raise HTTPException(status_code=400, detail="Bucket name is required")

    bucket_data = await get_or_create_bucket(db, str(project.id), request.bucket)
    
    db_bucket = Bucket(**bucket_data)

    # Remove from MinIO
    storage_service.delete_object(bucket_name=db_bucket.physical_name, object_name=request.object_key)
    
    # Remove from DB
    await db.files.delete_one({
        "project_id": str(project.id),
        "bucket_name": request.bucket,
        "object_key": request.object_key
    })

    return FileDeleteResponse(status="deleted")

@router.post("/file/url", response_model=FileUrlResponse)
async def get_file_url(
    request: FileUrlRequest,
    project: Project = Depends(get_current_project),
    db = Depends(get_db)
):
    """Generate a temporary presigned URL to access a file"""
    if not request.bucket:
        raise HTTPException(status_code=400, detail="Bucket name is required")

    bucket_data = await get_or_create_bucket(db, str(project.id), request.bucket)
    
    db_bucket = Bucket(**bucket_data)

    # Verify file exists
    if not storage_service.check_object_exists(bucket_name=db_bucket.physical_name, object_name=request.object_key):
        raise HTTPException(status_code=404, detail="File not found")

    # Generate presigned GET URL
    presigned_url = storage_service.generate_presigned_url(
        bucket_name=db_bucket.physical_name,
        object_name=request.object_key,
        method="GET"
    )

    return FileUrlResponse(
        url=presigned_url,
        expires_in=request.expires_in
    )
