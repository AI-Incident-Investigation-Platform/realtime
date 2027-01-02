from typing import Any
from uuid import uuid4

from aiip_kit.rate_limit import BudgetError
from fastapi import Response, WebSocket
from fastapi.responses import JSONResponse
from starlette.websockets import WebSocketDisconnect

from src.api.exc.events import SocketDisconnectedError


class WebSocketTransport:
    def __init__(self, websocket: WebSocket) -> None:
        self._websocket = websocket

    async def deny_budget(self, error: BudgetError) -> None:
        if "websocket.http.response" in self._websocket.scope.get("extensions", {}):
            request_id = uuid4().hex
            await self._websocket.send_denial_response(
                JSONResponse(
                    error.body(request_id),
                    error.status,
                    {**error.headers, "X-Request-ID": request_id},
                )
            )
        else:
            await self.close(code=1013)

    async def deny_unavailable(self) -> None:
        if "websocket.http.response" in self._websocket.scope.get("extensions", {}):
            await self._websocket.send_denial_response(Response(status_code=503))
        else:
            await self.close(code=1012)

    async def accept(self) -> None:
        try:
            await self._websocket.accept()
        except WebSocketDisconnect as exc:
            raise SocketDisconnectedError from exc

    async def receive(self) -> bytes | None:
        message = await self._websocket.receive()
        if message["type"] == "websocket.disconnect":
            return None
        body = message.get("bytes")
        return body if body is not None else (message.get("text") or "").encode()

    async def send_json(self, event: dict[str, Any]) -> None:
        try:
            await self._websocket.send_json(event)
        except WebSocketDisconnect as exc:
            raise SocketDisconnectedError from exc

    async def close(self, *, code: int) -> None:
        try:
            await self._websocket.close(code=code)
        except WebSocketDisconnect as exc:
            raise SocketDisconnectedError from exc
