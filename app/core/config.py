from typing import Optional
from pydantic import ConfigDict
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    model_config = ConfigDict(env_file=".env", extra="ignore")

    MINIO_ENDPOINT: str
    MINIO_ACCESS_KEY: str
    MINIO_SECRET_KEY: str
    MINIO_BUCKET: Optional[str] = None

    MONGO_URI: str
    MONGO_DB_NAME: str

    ADMIN_SECRET: str

    PRESIGNED_EXPIRY: int = 3600
    MINIO_SECURE: bool = True

    CORS_ORIGINS: str = "*"
    DEBUG: bool = False

    # Worker safety limits (prevent OOM on huge files)
    MAX_OPTIMIZE_IMAGE_BYTES: int = 50 * 1024 * 1024     # 50 MB
    MAX_SANITIZE_PDF_BYTES: int = 50 * 1024 * 1024       # 50 MB
    MAX_TRANSCODE_VIDEO_BYTES: int = 500 * 1024 * 1024   # 500 MB
    MAX_SCAN_FILE_BYTES: int = 50 * 1024 * 1024          # 50 MB

    # Incomplete multipart upload cleanup
    MULTIPART_ABORT_DAYS: int = 1

    # Simple rate limits (requests per minute)
    ADMIN_RATE_LIMIT_PER_MIN: int = 60
    UPLOAD_RATE_LIMIT_PER_MIN: int = 120

    REDIS_URL: str = "redis://localhost:6379/0"
    CLAMAV_HOST: str = "192.168.0.153"
    CLAMAV_PORT: int = 3310


settings = Settings()
