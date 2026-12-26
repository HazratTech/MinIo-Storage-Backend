from datetime import datetime, timezone
from typing import Annotated, Optional
from pydantic import BaseModel, BeforeValidator, ConfigDict, Field

# Helper for ObjectId
PyObjectId = Annotated[str, BeforeValidator(str)]


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


class Project(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    id: Optional[PyObjectId] = Field(alias="_id", default=None)
    name: str
    api_key: Optional[str] = None  # Returned once on create/regenerate; masked on list
    api_key_prefix: Optional[str] = None
    created_at: datetime = Field(default_factory=_utc_now)


class Bucket(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    id: Optional[PyObjectId] = Field(alias="_id", default=None)
    name: str
    physical_name: str
    project_id: str  # Store as string (ObjectId)
    is_public: bool = True
    created_at: datetime = Field(default_factory=_utc_now)


class ProjectCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=120)


class ProjectRead(Project):
    bucket_count: int = 0
    file_count: int = 0
    total_size: int = 0


class BucketCreate(BaseModel):
    name: str
    is_public: bool = True


class BucketRead(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    id: PyObjectId = Field(alias="_id")
    name: str
    physical_name: str
    is_public: bool = True
    created_at: datetime
