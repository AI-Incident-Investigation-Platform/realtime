import asyncio
import logging
import random
from contextlib import suppress
from datetime import UTC, datetime
from typing import Any, Protocol

from src.api.events.connection import Client
from src.api.events.dto import UnsubscribeCommand
from src.api.events.parser import WebSocketCommandParser
from src.api.events.services.subscription_service import SubscriptionService
from src.api.exc.events import FrameTooLargeError, SocketDisconnectedError
from src.core.config import cfg
from src.core.dragonfly.leases import ConnectionLeases
from src.core.incidents.exc import HistoryNotFoundError, HistoryUnavailableError
from src.core.security.authenticator import JwtAuthenticator

log = logging.getLogger(__name__)


class Socket(Protocol):
    async def accept(self) -> None: ...
    async def receive(self) -> bytes | None: ...
    async def send_json(self, event: dict[str, Any]) -> None: ...
    async def close(self, *, code: int) -> None: ...


class SocketService:
    """Обслуживает подключение: допуск, отправка и приём кадров, проверка аренды."""

    def __init__(
        self,
        subscriptions: SubscriptionService,
        auth: JwtAuthenticator,
        leases: ConnectionLeases,
        allowed_origins: frozenset[str],
    ) -> None:
        self._subscriptions = subscriptions
        self._auth = auth
        self._leases = leases
        self._allowed_origins = allowed_origins

    async def serve(self, socket: Socket, origin: str | None, token: str | None) -> None:
        if origin not in self._allowed_origins:
            await socket.close(code=4403)
            return
        try:
            principal = await self._auth.authenticate(token)
            connection_id = await self._leases.acquire(principal.session_id)
        except PermissionError:
            await socket.close(code=4401)
            return
        if connection_id is None:
            await socket.close(code=4403)
            return

        client = self._subscriptions.add(principal)
        try:
            await socket.accept()
            await self._run(socket, client, connection_id)
        except SocketDisconnectedError:
            pass
        finally:
            try:
                await self._subscriptions.remove(client)
            finally:
                await self._leases.release(principal.session_id, connection_id)

    async def _run(self, socket: Socket, client: Client, connection_id: str) -> None:
        sender = asyncio.create_task(self._send(socket, client))
        tasks = (
            sender,
            asyncio.create_task(self._receive(socket, client)),
            asyncio.create_task(self._maintain(client, connection_id)),
        )
        try:
            while client.close_code is None and not any(task.done() for task in tasks):
                await asyncio.sleep(cfg.socket.drain_interval)
            for task in tasks:
                if task.done() and not task.cancelled() and task.exception() is not None:
                    log.error("WebSocket task failed", exc_info=task.exception())
                    client.close_code = 1012
            if client.close_code is not None:
                with suppress(TimeoutError):
                    await asyncio.wait_for(sender, timeout=cfg.socket.sender_shutdown_timeout)
                with suppress(SocketDisconnectedError, RuntimeError):
                    await socket.close(code=client.close_code)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    @staticmethod
    async def _send(socket: Socket, client: Client) -> None:
        while client.close_code is None:
            try:
                event = await asyncio.wait_for(
                    client.outgoing.get(), timeout=cfg.socket.outgoing_poll_timeout
                )
            except TimeoutError:
                continue
            if client.close_code in {4401, 4403}:
                return
            await socket.send_json(event)
        while client.close_code not in {4401, 4403} and not client.outgoing.empty():
            await socket.send_json(client.outgoing.get_nowait())

    async def _receive(self, socket: Socket, client: Client) -> None:
        while client.close_code is None:
            frame = await socket.receive()
            if frame is None:
                return
            subscription_id = ""
            try:
                command = WebSocketCommandParser.parse(frame)
                subscription_id = command.subscription_id
                if isinstance(command, UnsubscribeCommand):
                    await self._subscriptions.unsubscribe(client, subscription_id)
                else:
                    await self._subscriptions.subscribe(client, command)
            except FrameTooLargeError:
                client.close_code = 1009
                return
            except ValueError, KeyError, TypeError:
                self._offer_error(
                    client, subscription_id, "invalid_request", "Invalid subscription command"
                )
            except PermissionError:
                if client.close_code is not None:
                    return
                self._offer_error(client, subscription_id, "forbidden", "Access denied")
            except HistoryNotFoundError:
                self._offer_error(client, subscription_id, "not_found", "Subscription unavailable")
            except HistoryUnavailableError:
                self._offer_error(
                    client, subscription_id, "unavailable", "Subscription unavailable"
                )

    async def _maintain(self, client: Client, connection_id: str) -> None:
        max_age = random.uniform(1800, 3600)
        started = asyncio.get_running_loop().time()
        checks = 0
        while client.close_code is None:
            await asyncio.sleep(cfg.socket.lease_check_interval)
            if client.close_code is not None:
                return
            if asyncio.get_running_loop().time() - started >= max_age:
                client.close_code = 1012
            elif not await self._leases.renew(client.principal.session_id, connection_id):
                client.close_code = 4403
            else:
                await self._subscriptions.check_permissions(client)
                checks += 1
                if checks % 3 == 0:
                    client.offer(
                        {"type": "heartbeat", "occurred_at": datetime.now(UTC).isoformat()}
                    )

    @staticmethod
    def _offer_error(client: Client, subscription_id: str, code: str, message: str) -> None:
        client.offer(
            {
                "type": "subscription.error",
                "subscription_id": subscription_id,
                "error": {"code": code, "message": message},
            }
        )
