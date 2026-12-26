from datetime import datetime, timezone
from typing import Annotated, Optional
from pydantic import BaseModel, BeforeValidator, ConfigDict, Field

# Helper for ObjectId
PyObjectId = Annotated[str, BeforeValidator(str)]


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


class File(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    id: Optional[PyObjectId] = Field(alias="_id", default=None)
    project_id: str
    bucket_name: str  # Logical name
    object_key: str
    size: int
    content_type: str
    created_at: datetime = Field(default_factory=_utc_now)

    # Processing Status
    status: str = "pending"  # pending, clean, infected, optimized, sanitized, transcoded, skipped_too_large, *_failed
    scan_result: Optional[str] = None
    optimized_version: Optional[str] = None  # Object key of generated/optimized file
