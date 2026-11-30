import logging
from typing import Annotated

import psycopg
from botocore.exceptions import BotoCoreError, ClientError
from fastapi import APIRouter, Depends
from fastapi.responses import JSONResponse

from ..config import Settings, get_settings
from ..database.postgres import check_postgres_connection
from ..services.object_storage import check_s3_connection

router = APIRouter(tags=["Health"])
logger = logging.getLogger(__name__)


@router.get("/health")
def health_check(
    settings: Annotated[Settings, Depends(get_settings)],
):
    return {
        "status": "healthy",
        "service": settings.app_name,
        "version": settings.app_version,
        "environment": settings.environment,
    }


@router.get("/ready")
def readiness_check(
    settings: Annotated[Settings, Depends(get_settings)],
):
    checks = {
        "postgres": False,
        "object_storage": False,
    }

    try:
        checks["postgres"] = check_postgres_connection(settings)
    except psycopg.Error as exc:
        logger.warning(
            "PostgreSQL readiness check failed: %s",
            type(exc).__name__,
        )

    try:
        checks["object_storage"] = check_s3_connection(settings)
    except (BotoCoreError, ClientError) as exc:
        logger.warning(
            "Object storage readiness check failed: %s",
            type(exc).__name__,
        )

    ready = all(checks.values())

    return JSONResponse(
        status_code=200 if ready else 503,
        content={
            "status": "ready" if ready else "unavailable",
            "checks": checks,
        },
    )
