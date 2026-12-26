import json
import logging
from datetime import timedelta
from typing import List, Optional

from minio import Minio
from minio.commonconfig import Filter
from minio.datatypes import Part
from minio.error import S3Error
from minio.lifecycleconfig import (
    AbortIncompleteMultipartUpload,
    LifecycleConfig,
    Rule,
)

from app.core.config import settings

logger = logging.getLogger(__name__)


class StorageService:
    def __init__(self):
        self.client = Minio(
            endpoint=settings.MINIO_ENDPOINT,
            access_key=settings.MINIO_ACCESS_KEY,
            secret_key=settings.MINIO_SECRET_KEY,
            secure=settings.MINIO_SECURE,
        )

    def generate_presigned_url(
        self,
        bucket_name: str,
        object_name: str,
        method: str = "PUT",
        expires_in: Optional[int] = None,
    ) -> str:
        expiry_seconds = expires_in if expires_in is not None else settings.PRESIGNED_EXPIRY
        expiry_seconds = max(1, min(604800, int(expiry_seconds)))
        if method != "PUT":
            return self.client.get_presigned_url(
                method=method,
                bucket_name=bucket_name,
                object_name=object_name,
                expires=timedelta(seconds=expiry_seconds),
            )
        return self.client.presigned_put_object(
            bucket_name=bucket_name,
            object_name=object_name,
            expires=timedelta(seconds=expiry_seconds),
        )

    def create_multipart_upload(
        self,
        bucket_name: str,
        object_name: str,
        content_type: str,
        content_disposition: Optional[str] = None,
    ) -> str:
        headers = {"Content-Type": content_type or "application/octet-stream"}
        if content_disposition:
            headers["Content-Disposition"] = content_disposition
        return self.client._create_multipart_upload(
            bucket_name=bucket_name,
            object_name=object_name,
            headers=headers,
        )

    def generate_presigned_part_url(
        self,
        bucket_name: str,
        object_name: str,
        upload_id: str,
        part_number: int,
        expires_in: Optional[int] = None,
    ) -> str:
        expiry_seconds = expires_in if expires_in is not None else settings.PRESIGNED_EXPIRY
        expiry_seconds = max(1, min(604800, int(expiry_seconds)))
        return self.client.get_presigned_url(
            method="PUT",
            bucket_name=bucket_name,
            object_name=object_name,
            expires=timedelta(seconds=expiry_seconds),
            extra_query_params={
                "partNumber": str(part_number),
                "uploadId": upload_id,
            },
        )

    def complete_multipart_upload(
        self,
        bucket_name: str,
        object_name: str,
        upload_id: str,
        parts: List[dict],
    ):
        sorted_parts = sorted(parts, key=lambda p: p["part_number"])
        minio_parts = []
        for p in sorted_parts:
            # minio._complete_multipart_upload wraps etag in double quotes when serializing XML,
            # so strip any surrounding quotes first to avoid double-quoting (""etag"").
            clean_etag = p["etag"].strip().strip('"')
            if not clean_etag:
                raise ValueError(f"Empty ETag for part {p['part_number']}")
            minio_parts.append(Part(part_number=p["part_number"], etag=clean_etag))

        return self.client._complete_multipart_upload(
            bucket_name=bucket_name,
            object_name=object_name,
            upload_id=upload_id,
            parts=minio_parts,
        )

    def abort_multipart_upload(
        self,
        bucket_name: str,
        object_name: str,
        upload_id: str,
    ):
        self.client._abort_multipart_upload(
            bucket_name=bucket_name,
            object_name=object_name,
            upload_id=upload_id,
        )

    def ensure_bucket_provisioned(self, physical_name: str, is_public: bool = True) -> None:
        if not self.client.bucket_exists(bucket_name=physical_name):
            self.client.make_bucket(bucket_name=physical_name)
            if is_public:
                policy = {
                    "Version": "2012-10-17",
                    "Statement": [
                        {
                            "Effect": "Allow",
                            "Principal": {"AWS": "*"},
                            "Action": ["s3:GetObject"],
                            "Resource": [f"arn:aws:s3:::{physical_name}/*"],
                        }
                    ],
                }
                self.client.set_bucket_policy(
                    bucket_name=physical_name,
                    policy=json.dumps(policy),
                )
            self.ensure_multipart_lifecycle_rule(physical_name, days=settings.MULTIPART_ABORT_DAYS)

    def ensure_multipart_lifecycle_rule(self, bucket_name: str, days: int = 1) -> bool:
        """Best-effort lifecycle rule to clean up abandoned multipart uploads."""
        try:
            config = LifecycleConfig(
                [
                    Rule(
                        status="Enabled",
                        rule_filter=Filter(prefix=""),
                        rule_id="abort-incomplete-multipart",
                        abort_incomplete_multipart_upload=AbortIncompleteMultipartUpload(
                            days_after_initiation=max(1, int(days))
                        ),
                    )
                ]
            )
            self.client.set_bucket_lifecycle(bucket_name=bucket_name, config=config)
            return True
        except Exception as exc:
            logger.warning(
                "Could not set multipart abort lifecycle rule on bucket %s: %s",
                bucket_name,
                exc,
            )
            return False

    def check_object_exists_status(self, bucket_name: str, object_name: str) -> Optional[bool]:
        """
        Returns:
          - True if object exists in storage
          - False if storage explicitly confirms it does not exist (NoSuchKey / NoSuchBucket)
          - None if storage denied/failed stat_object (caller can fall back to DB record)
        """
        try:
            self.client.stat_object(bucket_name=bucket_name, object_name=object_name)
            return True
        except S3Error as exc:
            if exc.code in {"NoSuchKey", "NoSuchObject", "NoSuchBucket"}:
                return False
            logger.warning(
                "stat_object failed for %s/%s (code=%s); falling back",
                bucket_name,
                object_name,
                exc.code,
            )
            return None
        except Exception as exc:
            logger.warning("Unexpected stat_object error for %s/%s: %s", bucket_name, object_name, exc)
            return None

    def check_object_exists(self, bucket_name: str, object_name: str) -> bool:
        return self.check_object_exists_status(bucket_name, object_name) is True

    def delete_object(self, bucket_name: str, object_name: str):
        self.client.remove_object(bucket_name=bucket_name, object_name=object_name)

    def get_object_stats(self, bucket_name: str, object_name: str):
        return self.client.stat_object(bucket_name=bucket_name, object_name=object_name)


storage_service = StorageService()
