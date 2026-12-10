from dishka.integrations.fastapi import DishkaRoute, FromDishka
from fastapi import APIRouter
from fastapi.responses import JSONResponse, Response

from src.api.health.service import HealthService

router = APIRouter(route_class=DishkaRoute)


@router.get("/health/live", include_in_schema=False)
@router.get("/health")
async def live() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/health/ready", include_in_schema=False)
@router.get("/ready")
async def ready(service: FromDishka[HealthService]) -> Response:
    if await service.ready():
        return JSONResponse({"status": "ok"})
    return JSONResponse({"status": "unavailable"}, status_code=503)
