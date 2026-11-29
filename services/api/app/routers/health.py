from typing import Annotated

from fastapi import APIRouter, Depends

from ..config import Settings, get_settings

router = APIRouter(tags=["Health"])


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
