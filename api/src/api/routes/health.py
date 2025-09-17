# src/api/routes/health.py
from fastapi import APIRouter
from datetime import datetime, timezone
from ...config.settings import settings

router = APIRouter()

@router.get("/health")
def health():
    return {
        "status": "ok",
        "service": settings.APP_NAME,
        "version": settings.APP_VERSION,
        "environment": settings.ENVIRONMENT,
        "time_utc": datetime.now(timezone.utc).isoformat(),
    }
