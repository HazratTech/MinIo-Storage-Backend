import asyncio
import logging
import time
from collections import defaultdict, deque
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles

from app.api.admin import router as admin_router
from app.api.buckets import router as buckets_router
from app.api.routes import router as api_router
from app.core.config import settings
from app.core.database import db, ensure_indexes
from app.services.storage import storage_service
from app.worker import close_sync_client

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    db.connect()
    try:
        await ensure_indexes(db.db)
        logger.info("Database indexes ensured")
    except Exception:
        logger.exception("Failed to ensure database indexes at startup")
    yield
    close_sync_client()
    db.close()


app = FastAPI(title="MinIO File Backend", lifespan=lifespan)

# CORS middleware (configurable via CORS_ORIGINS env var, comma-separated)
cors_origins = [o.strip() for o in settings.CORS_ORIGINS.split(",") if o.strip()] or ["*"]
app.add_middleware(
    CORSMiddleware,
    allow_origins=cors_origins,
    allow_credentials="*" not in cors_origins,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Simple sliding-window in-memory rate limiter (per IP & path bucket)
_rate_buckets: dict[tuple[str, str], deque[float]] = defaultdict(deque)
_RATE_WINDOW_SECONDS = 60.0


def _client_ip(request: Request) -> str:
    forwarded = request.headers.get("cf-connecting-ip") or request.headers.get("x-forwarded-for")
    if forwarded:
        return forwarded.split(",")[0].strip()
    return request.client.host if request.client else "unknown"


@app.middleware("http")
async def security_and_rate_limit_middleware(request: Request, call_next):
    path = request.url.path
    limit = None
    bucket_label = None

    if path.startswith("/admin") or path.startswith("/bucket_delete_root"):
        limit = settings.ADMIN_RATE_LIMIT_PER_MIN
        bucket_label = "admin"
    elif path.startswith("/upload"):
        limit = settings.UPLOAD_RATE_LIMIT_PER_MIN
        bucket_label = "upload"

    if limit and limit > 0:
        now = time.monotonic()
        key = (_client_ip(request), bucket_label)
        dq = _rate_buckets[key]
        cutoff = now - _RATE_WINDOW_SECONDS
        while dq and dq[0] < cutoff:
            dq.popleft()
        if len(dq) >= limit:
            return JSONResponse(status_code=429, content={"detail": "Rate limit exceeded"})
        dq.append(now)

    response: Response = await call_next(request)
    response.headers.setdefault("X-Content-Type-Options", "nosniff")
    if not path.startswith("/dashboard"):
        response.headers.setdefault("X-Frame-Options", "DENY")
    return response


app.include_router(api_router)
app.include_router(admin_router, prefix="/admin", tags=["Admin"])
app.include_router(buckets_router, tags=["Buckets"])

app.mount("/dashboard", StaticFiles(directory="app/dashboard", html=True), name="dashboard")


@app.get("/")
async def root():
    return RedirectResponse(url="/dashboard")


if settings.DEBUG:
    @app.get("/test")
    async def test():
        return {"test": "test"}


@app.get("/health")
async def health_check():
    checks = {"mongo": False, "minio": False}
    try:
        if db.db is not None:
            await asyncio.wait_for(db.db.command("ping"), timeout=3.0)
            checks["mongo"] = True
    except Exception as exc:
        logger.warning("Health check MongoDB failure: %s", exc)

    try:
        await asyncio.wait_for(asyncio.to_thread(storage_service.client.list_buckets), timeout=3.0)
        checks["minio"] = True
    except Exception as exc:
        logger.warning("Health check MinIO failure: %s", exc)

    if all(checks.values()):
        return {"status": "ok"}
    return JSONResponse(status_code=503, content={"status": "degraded", "checks": checks})


@app.get("/favicon.ico", include_in_schema=False)
async def favicon():
    return Response(status_code=204)
