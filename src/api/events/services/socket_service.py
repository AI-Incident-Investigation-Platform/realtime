import asyncio
import logging
import random
from contextlib import suppress
from datetime import UTC, datetime
from typing import Any, Protocol

from aiip_kit.rate_limit import BudgetError
from redis.exceptions import RedisError

from src.api.events.connection import Client
from src.api.events.dto import UnsubscribeCommand
from src.api.events.parser import WebSocketCommandParser
from src.api.events.services.subscription_service import SubscriptionService
from src.api.exc.events import FrameTooLargeError, SocketDisconnectedError
from src.core.config import cfg
from src.core.dragonfly.leases import ConnectionLeases
from src.core.incidents.exc import HistoryNotFoundError, HistoryUnavailableError
from src.core.security.authenticator import JwksUnavailableError, JwtAuthenticator

log = logging.getLogger(__name__)


class Socket(Protocol):
    async def deny_budget(self, error: BudgetError) -> None: ...
    async def deny_unavailable(self) -> None: ...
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
        except BudgetError as exc:
            await socket.deny_budget(exc)
            return
        except JwksUnavailableError, RedisError:
            await socket.deny_unavailable()
            return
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
        # Читаем disconnect и во время подписки. Команды выполняются по одной в порядке FIFO.
        commands: asyncio.Queue[bytes] = asyncio.Queue(64)
        sender = asyncio.create_task(self._send(socket, client))
        tasks = (
            sender,
            asyncio.create_task(self._receive(socket, client, commands)),
            asyncio.create_task(self._process(client, commands)),
            asyncio.create_task(self._maintain(client, connection_id)),
            client.closing,
        )
        try:
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in tasks:
                if task.done() and not task.cancelled() and task.exception() is not None:
                    log.error("WebSocket task failed", exc_info=task.exception())
                    client.close_code = 1012
            if client.close_code is not None:
                if client.close_code in {4401, 4403}:
                    sender.cancel()
                    await asyncio.gather(sender, return_exceptions=True)
                elif not sender.done():
                    with suppress(TimeoutError, SocketDisconnectedError):
                        await asyncio.wait_for(sender, timeout=cfg.socket.sender_shutdown_timeout)
                with suppress(SocketDisconnectedError, RuntimeError):
                    await socket.close(code=client.close_code)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    @staticmethod
    async def _send(socket: Socket, client: Client) -> None:
        while True:
            try:
                event = await client.outgoing.get()
            except asyncio.QueueShutDown:
                return
            if client.close_code in {4401, 4403}:
                return
            await socket.send_json(event)

    @staticmethod
    async def _receive(socket: Socket, client: Client, commands: asyncio.Queue[bytes]) -> None:
        while client.close_code is None:
            frame = await socket.receive()
            if frame is None:
                return
            # Оставляем признак превышения лимита, чтобы вернуть 1009 по порядку.
            frame = frame[: WebSocketCommandParser.MAX_FRAME_SIZE + 1]
            try:
                commands.put_nowait(frame)
            except asyncio.QueueFull:
                client.close_code = 1012
                return

    async def _process(self, client: Client, commands: asyncio.Queue[bytes]) -> None:
        while client.close_code is None:
            frame = await commands.get()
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
            else:
                watched = [
                    (sub, sub.revision)
                    for sub in client.subscriptions.values()
                    if sub.revision is not None and not sub.catching_up
                ]
                revisions = await self._leases.renew_and_read(
                    client.principal.session_id, connection_id, [sub.route for sub, _ in watched]
                )
                if revisions is None:
                    client.close_code = 4403
                    return
                await self._subscriptions.check_permissions(client)
                if client.close_code is not None:
                    return
                for (sub, before), current in zip(watched, revisions, strict=True):
                    if (
                        client.subscriptions.get(sub.subscription_id) is sub
                        and sub.revision == before
                    ):
                        sub.observe_marker(current)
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
