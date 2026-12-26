from minio import Minio
from minio.datatypes import Part
from datetime import timedelta
from typing import List
from app.core.config import settings

class StorageService:
    def __init__(self):
        self.client = Minio(
            endpoint=settings.MINIO_ENDPOINT,
            access_key=settings.MINIO_ACCESS_KEY,
            secret_key=settings.MINIO_SECRET_KEY,
            secure=settings.MINIO_SECURE
        )

    def generate_presigned_url(self, bucket_name: str, object_name: str, method: str = "PUT") -> str:
        # method argument is ignored if we use presigned_put_object, 
        # but we keep the signature for compatibility or just use it.
        if method != "PUT":
             # Fallback for other methods if needed, or just error.
             return self.client.get_presigned_url(
                method=method,
                bucket_name=bucket_name,
                object_name=object_name,
                expires=timedelta(seconds=settings.PRESIGNED_EXPIRY),
            )
            
        return self.client.presigned_put_object(
            bucket_name=bucket_name,
            object_name=object_name,
            expires=timedelta(seconds=settings.PRESIGNED_EXPIRY),
        )

    def create_multipart_upload(self, bucket_name: str, object_name: str, content_type: str) -> str:
        headers = {"Content-Type": content_type or "application/octet-stream"}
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
        expires_in: int = None,
    ) -> str:
        expiry_seconds = expires_in if expires_in is not None else settings.PRESIGNED_EXPIRY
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

    def abort_multipart_upload(self, bucket_name: str, object_name: str, upload_id: str):
        self.client._abort_multipart_upload(
            bucket_name=bucket_name,
            object_name=object_name,
            upload_id=upload_id,
        )

    def check_object_exists(self, bucket_name: str, object_name: str) -> bool:
        try:
            self.client.stat_object(bucket_name=bucket_name, object_name=object_name)
            return True
        except Exception:
            return False

    def delete_object(self, bucket_name: str, object_name: str):
        self.client.remove_object(bucket_name=bucket_name, object_name=object_name)

    def get_object_stats(self, bucket_name: str, object_name: str):
        return self.client.stat_object(bucket_name=bucket_name, object_name=object_name)

storage_service = StorageService()
