from dishka.integrations.fastapi import FromDishka, inject
from fastapi import APIRouter, WebSocket

from src.api.events.services.socket_service import SocketService
from src.api.events.transport import WebSocketTransport

router = APIRouter(prefix="/ws/v1")


@router.websocket("/events")
@inject
async def events(websocket: WebSocket, service: FromDishka[SocketService]) -> None:
    await service.serve(
        WebSocketTransport(websocket),
        websocket.headers.get("origin"),
        websocket.cookies.get("access_token"),
    )
