"""
One-off script to apply the AbortIncompleteMultipartUpload lifecycle rule
to all existing buckets managed by this backend.
"""
from app.core.config import settings
from app.services.storage import storage_service


def main():
    buckets = storage_service.client.list_buckets()
    print(f"Found {len(buckets)} bucket(s). Applying {settings.MULTIPART_ABORT_DAYS}-day incomplete multipart abort rule...")
    ok = 0
    for b in buckets:
        if storage_service.ensure_multipart_lifecycle_rule(b.name, days=settings.MULTIPART_ABORT_DAYS):
            print(f"  OK: {b.name}")
            ok += 1
        else:
            print(f"  SKIPPED (check permissions/logs): {b.name}")
    print(f"Done: {ok}/{len(buckets)} bucket(s) updated.")


if __name__ == "__main__":
    main()
