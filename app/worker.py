import io
import logging
import os
import subprocess
import tempfile
from typing import Optional

import certifi
import clamd
from bson import ObjectId
from PIL import Image
from pymongo import MongoClient
from pypdf import PdfReader, PdfWriter

from app.core.config import settings
from app.services.storage import storage_service

logger = logging.getLogger(__name__)

_STREAM_CHUNK_BYTES = 1024 * 1024  # 1 MB
_mongo_client: Optional[MongoClient] = None


def get_minio_client():
    return storage_service.client


def get_sync_db():
    global _mongo_client
    if _mongo_client is None:
        _mongo_client = MongoClient(
            settings.MONGO_URI,
            tlsCAFile=certifi.where(),
            serverSelectionTimeoutMS=5000,
        )
    return _mongo_client[settings.MONGO_DB_NAME]


def close_sync_client() -> None:
    global _mongo_client
    if _mongo_client is not None:
        _mongo_client.close()
        _mongo_client = None
        logger.info("Closed worker sync MongoDB client")


def get_clamav_client():
    try:
        return clamd.ClamdNetworkSocket(settings.CLAMAV_HOST, settings.CLAMAV_PORT)
    except Exception:
        return None


def _safe_remove(path: Optional[str]) -> None:
    if path and os.path.exists(path):
        try:
            os.remove(path)
        except OSError as exc:
            logger.warning("Failed to remove temp file %s: %s", path, exc)


def _download_to_tempfile(bucket_name: str, object_key: str, max_bytes: int) -> Optional[str]:
    """Stream object from MinIO to a temp file; returns None if object exceeds max_bytes."""
    client = get_minio_client()
    suffix = os.path.splitext(object_key)[1]
    tmp_path = None
    response = None
    total = 0
    try:
        response = client.get_object(bucket_name=bucket_name, object_name=object_key)
        with tempfile.NamedTemporaryFile(delete=False, suffix=suffix) as tmp_file:
            tmp_path = tmp_file.name
            for chunk in response.stream(_STREAM_CHUNK_BYTES):
                total += len(chunk)
                if total > max_bytes:
                    tmp_file.close()
                    _safe_remove(tmp_path)
                    return None
                tmp_file.write(chunk)
        return tmp_path
    except Exception:
        _safe_remove(tmp_path)
        raise
    finally:
        if response is not None:
            response.close()
            response.release_conn()


def scan_file(bucket_name: str, object_key: str, file_id: str):
    """Synchronous worker (runs in FastAPI threadpool, never blocks event loop)."""
    logger.info("Scanning file: %s/%s (ID: %s)", bucket_name, object_key, file_id)

    cd = get_clamav_client()
    if not cd:
        logger.warning("ClamAV not available, skipping scan for %s", object_key)
        return {"status": "skipped", "reason": "ClamAV unavailable"}

    db = get_sync_db()
    tmp_path = None
    try:
        tmp_path = _download_to_tempfile(bucket_name, object_key, settings.MAX_SCAN_FILE_BYTES)
        if tmp_path is None:
            db.files.update_one(
                {"_id": ObjectId(file_id)},
                {"$set": {"status": "skipped_too_large", "scan_result": "Exceeded scan size limit"}},
            )
            return {"status": "skipped_too_large", "file": object_key}

        with open(tmp_path, "rb") as f:
            scan_result = cd.instream(f)

        status = "clean"
        result_details = "Clean"

        if scan_result and scan_result.get("stream") and scan_result["stream"][0] == "FOUND":
            status = "infected"
            result_details = scan_result["stream"][1]
            logger.warning("VIRUS DETECTED in %s: %s", object_key, result_details)

        db.files.update_one(
            {"_id": ObjectId(file_id)},
            {"$set": {"status": status, "scan_result": result_details}},
        )
        return {"status": status, "file": object_key, "details": result_details}
    except Exception as exc:
        logger.exception("Error scanning file %s/%s", bucket_name, object_key)
        db.files.update_one(
            {"_id": ObjectId(file_id)},
            {"$set": {"status": "error", "scan_result": "Scan failed"}},
        )
        return {"status": "error", "error": str(exc)}
    finally:
        _safe_remove(tmp_path)


def optimize_image(bucket_name: str, object_key: str, file_id: str):
    """
    Synchronous worker (runs in FastAPI threadpool).
    Writes optimized WebP copy to `<base>_optimized.webp` and records it in
    `optimized_version`, preserving the original object's extension and MIME type.
    """
    logger.info("Optimizing image: %s/%s (ID: %s)", bucket_name, object_key, file_id)

    db = get_sync_db()
    tmp_path = None
    try:
        tmp_path = _download_to_tempfile(bucket_name, object_key, settings.MAX_OPTIMIZE_IMAGE_BYTES)
        if tmp_path is None:
            logger.info("Skipping image optimization (too large): %s", object_key)
            db.files.update_one(
                {"_id": ObjectId(file_id)},
                {"$set": {"status": "skipped_too_large"}},
            )
            return {"status": "skipped_too_large", "original": object_key}

        with Image.open(tmp_path) as img:
            if img.mode in ("RGBA", "P"):
                img = img.convert("RGB")

            max_width = 1920
            if img.width > max_width:
                ratio = max_width / img.width
                new_height = int(img.height * ratio)
                img = img.resize((max_width, new_height), Image.Resampling.LANCZOS)

            output = io.BytesIO()
            img.save(output, format="WEBP", quality=80, optimize=True)
            output_size = output.getbuffer().nbytes
            output.seek(0)

        optimized_key = f"{os.path.splitext(object_key)[0]}_optimized.webp"
        get_minio_client().put_object(
            bucket_name=bucket_name,
            object_name=optimized_key,
            data=output,
            length=output_size,
            content_type="image/webp",
        )

        db.files.update_one(
            {"_id": ObjectId(file_id)},
            {"$set": {"status": "optimized", "optimized_version": optimized_key}},
        )
        return {"status": "optimized", "original": object_key, "new_key": optimized_key}
    except Exception as exc:
        logger.exception("Error optimizing image %s/%s", bucket_name, object_key)
        db.files.update_one(
            {"_id": ObjectId(file_id)},
            {"$set": {"status": "optimization_failed", "scan_result": "Image optimization failed"}},
        )
        return {"status": "error", "error": str(exc)}
    finally:
        _safe_remove(tmp_path)


def transcode_video(bucket_name: str, object_key: str, file_id: str):
    """Synchronous worker (runs in FastAPI threadpool) with streamed I/O and guaranteed /tmp cleanup."""
    logger.info("Transcoding video: %s/%s (ID: %s)", bucket_name, object_key, file_id)

    db = get_sync_db()
    tmp_input_path = None
    tmp_output_path = None
    try:
        tmp_input_path = _download_to_tempfile(bucket_name, object_key, settings.MAX_TRANSCODE_VIDEO_BYTES)
        if tmp_input_path is None:
            logger.info("Skipping video transcode (too large): %s", object_key)
            db.files.update_one(
                {"_id": ObjectId(file_id)},
                {"$set": {"status": "skipped_too_large"}},
            )
            return {"status": "skipped_too_large", "original": object_key}

        tmp_output_path = os.path.splitext(tmp_input_path)[0] + "_transcoded.mp4"
        cmd = [
            "ffmpeg", "-y",
            "-i", tmp_input_path,
            "-c:v", "libx264",
            "-preset", "fast",
            "-c:a", "aac",
            tmp_output_path,
        ]
        subprocess.run(cmd, check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=600)

        transcoded_key = f"{os.path.splitext(object_key)[0]}_transcoded.mp4"
        file_stat = os.stat(tmp_output_path)
        with open(tmp_output_path, "rb") as f:
            get_minio_client().put_object(
                bucket_name=bucket_name,
                object_name=transcoded_key,
                data=f,
                length=file_stat.st_size,
                content_type="video/mp4",
            )

        db.files.update_one(
            {"_id": ObjectId(file_id)},
            {"$set": {"status": "transcoded", "optimized_version": transcoded_key}},
        )
        return {"status": "transcoded", "original": object_key, "transcoded": transcoded_key}
    except Exception as exc:
        logger.exception("Error transcoding video %s/%s", bucket_name, object_key)
        db.files.update_one(
            {"_id": ObjectId(file_id)},
            {"$set": {"status": "transcoding_failed", "scan_result": "Video transcoding failed"}},
        )
        return {"status": "error", "error": str(exc)}
    finally:
        _safe_remove(tmp_input_path)
        _safe_remove(tmp_output_path)


def sanitize_document(bucket_name: str, object_key: str, file_id: str):
    """Synchronous worker (runs in FastAPI threadpool) with streamed download and guaranteed cleanup."""
    logger.info("Sanitizing document: %s/%s (ID: %s)", bucket_name, object_key, file_id)

    db = get_sync_db()
    tmp_path = None
    try:
        tmp_path = _download_to_tempfile(bucket_name, object_key, settings.MAX_SANITIZE_PDF_BYTES)
        if tmp_path is None:
            logger.info("Skipping PDF sanitization (too large): %s", object_key)
            db.files.update_one(
                {"_id": ObjectId(file_id)},
                {"$set": {"status": "skipped_too_large"}},
            )
            return {"status": "skipped_too_large", "original": object_key}

        with open(tmp_path, "rb") as f:
            reader = PdfReader(f)
            writer = PdfWriter()
            for page in reader.pages:
                writer.add_page(page)
            writer.add_metadata({})

            output = io.BytesIO()
            writer.write(output)
            output_size = output.getbuffer().nbytes
            output.seek(0)

        get_minio_client().put_object(
            bucket_name=bucket_name,
            object_name=object_key,
            data=output,
            length=output_size,
            content_type="application/pdf",
        )

        db.files.update_one(
            {"_id": ObjectId(file_id)},
            {"$set": {"status": "sanitized", "size": output_size}},
        )
        return {"status": "sanitized", "original": object_key, "sanitized": object_key}
    except Exception as exc:
        logger.exception("Error sanitizing document %s/%s", bucket_name, object_key)
        db.files.update_one(
            {"_id": ObjectId(file_id)},
            {"$set": {"status": "sanitization_failed", "scan_result": "Document sanitization failed"}},
        )
        return {"status": "error", "error": str(exc)}
    finally:
        _safe_remove(tmp_path)
