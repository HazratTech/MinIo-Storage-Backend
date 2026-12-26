from pydantic import BaseModel, Field
from typing import Optional, List

class UploadInitRequest(BaseModel):
    filename: str
    file_type: str
    file_size: int
    folder: Optional[str] = None
    bucket: str
    preserve_filename: bool = False

class UploadInitResponse(BaseModel):
    upload_url: str
    object_key: str
    final_url: str
    expires_in: int

class UploadCompleteRequest(BaseModel):
    object_key: str
    file_size: int
    file_type: str
    bucket: str
    optimize: bool = True

class UploadCompleteResponse(BaseModel):
    object_key: str
    final_url: str
    mime: str
    size: int

class MultipartUploadInitRequest(BaseModel):
    filename: str
    file_type: str
    file_size: int = Field(..., gt=0)
    bucket: str
    folder: Optional[str] = None
    part_size: int = 16777216  # 16 MB default (clamped to 5 MB - 64 MB)
    preserve_filename: bool = False

class MultipartPartUrl(BaseModel):
    part_number: int
    upload_url: str

class MultipartUploadInitResponse(BaseModel):
    upload_id: str
    object_key: str
    final_url: str
    part_size: int
    parts: List[MultipartPartUrl]
    expires_in: int

class MultipartCompletedPart(BaseModel):
    part_number: int = Field(..., ge=1)
    etag: str

class MultipartUploadCompleteRequest(BaseModel):
    upload_id: str
    object_key: str
    bucket: str
    file_size: int
    file_type: str
    parts: List[MultipartCompletedPart] = Field(..., min_length=1)
    optimize: bool = False

class MultipartUploadAbortRequest(BaseModel):
    upload_id: str
    object_key: str
    bucket: str

class MultipartUploadAbortResponse(BaseModel):
    status: str

class FileDeleteRequest(BaseModel):
    object_key: str
    bucket: str

class FileDeleteResponse(BaseModel):
    status: str

class FileUrlRequest(BaseModel):
    object_key: str
    bucket: str
    expires_in: Optional[int] = 3600  # 1 hour default

class FileUrlResponse(BaseModel):
    url: str
    expires_in: int
