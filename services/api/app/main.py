from fastapi import FastAPI

from .config import get_settings
from .routers import health

settings = get_settings()

app = FastAPI(
    title=settings.app_name,
    version=settings.app_version,
    description=("Industrial and Geopolitical Intelligence Platform"),
    debug=settings.debug,
)

app.include_router(health.router)


@app.get("/", tags=["General"])
def root():
    return {
        "name": settings.app_name,
        "version": settings.app_version,
        "description": ("Industrial and Geopolitical Intelligence API"),
    }
