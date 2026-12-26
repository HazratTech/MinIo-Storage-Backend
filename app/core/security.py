import hashlib
import hmac
import logging

from fastapi import Depends, HTTPException, Security, status
from fastapi.security import APIKeyHeader

from app.core.config import settings
from app.core.database import get_db
from app.models.project import Project

logger = logging.getLogger(__name__)

api_key_header = APIKeyHeader(name="Authorization", auto_error=False)
admin_secret_header = APIKeyHeader(name="X-Admin-Secret", auto_error=False)


def hash_api_key(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def mask_api_key(prefix: str) -> str:
    return f"{prefix}…" if prefix else "********"


def extract_api_token(raw_header: str) -> str:
    value = raw_header.strip()
    if not value:
        return ""
    if value.lower() == "apikey":
        return ""
    if value.lower().startswith("apikey "):
        parts = value.split(" ", 1)
        return parts[1].strip() if len(parts) == 2 else ""
    return value


async def get_current_project(
    api_key_header: str = Security(api_key_header),
    db=Depends(get_db),
) -> Project:
    if not api_key_header:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Could not validate credentials",
        )

    token = extract_api_token(api_key_header)
    if not token:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Invalid API Key",
        )

    token_hash = hash_api_key(token)

    # Prefer hashed lookup; fall back to legacy plaintext api_key and lazily migrate.
    project_data = await db.projects.find_one({"api_key_hash": token_hash})
    if not project_data:
        project_data = await db.projects.find_one({"api_key": token})
        if project_data:
            prefix = token[:8]
            try:
                await db.projects.update_one(
                    {"_id": project_data["_id"]},
                    {
                        "$set": {"api_key_hash": token_hash, "api_key_prefix": prefix},
                        "$unset": {"api_key": ""},
                    },
                )
                project_data["api_key_hash"] = token_hash
                project_data["api_key_prefix"] = prefix
                project_data.pop("api_key", None)
            except Exception:
                logger.exception("Failed to lazily migrate API key hash for project %s", project_data.get("_id"))

    if not project_data:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Invalid API Key",
        )

    # Never expose raw hash/secret on Project model returned downstream
    project_data.setdefault("api_key", mask_api_key(project_data.get("api_key_prefix", "")))
    return Project(**project_data)


async def verify_admin(
    secret: str = Security(admin_secret_header),
):
    if not secret or not hmac.compare_digest(secret, settings.ADMIN_SECRET):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid Admin Secret",
        )
    return True
