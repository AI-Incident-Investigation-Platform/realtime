"""A fresh exclusive RabbitMQ queue for each running replica."""

import asyncio
import contextlib
import json
import logging
from collections.abc import Awaitable, Callable
from typing import Any

import aio_pika
from aiip_kit.messaging.publisher import LIVE_REVISION, PROJECT_REVISION
from aio_pika.abc import (
    AbstractConnection,
    AbstractExchange,
    AbstractIncomingMessage,
    AbstractQueue,
)
from aio_pika.exceptions import ChannelInvalidStateError

from src.core.config.config import RabbitMQConfig
from src.core.rabbitmq.enums import LiveExchange

log = logging.getLogger(__name__)


class LiveBroker:
    def __init__(
        self,
        url: str,
        *,
        timeout: float = 3.0,
        retry_delay: float = 2.0,
        settings: RabbitMQConfig | None = None,
    ) -> None:
        self._url = url
        self._timeout = timeout
        self._retry_delay = retry_delay
        self._settings = settings or RabbitMQConfig()
        self._connection: AbstractConnection | None = None
        self._queue: AbstractQueue | None = None
        self._exchanges: dict[str, AbstractExchange] = {}
        self._ready = asyncio.Event()
        self._restored = asyncio.Event()
        self._closed = False
        self._watch: asyncio.Task[None] | None = None
        self._deliver: (
            Callable[[str, str, dict[str, Any], int | None, int | None], Awaitable[None]] | None
        ) = None
        self._on_loss: Callable[[], Awaitable[None]] | None = None
        self._on_restore: Callable[[], Awaitable[None]] | None = None

    @property
    def ready(self) -> bool:
        return (
            not self._closed
            and self._restored.is_set()
            and self._queue is not None
            and not self._queue.channel.is_closed
        )

    async def wait_ready(self) -> None:
        while not self.ready:
            if self._closed:
                raise asyncio.CancelledError
            # Канал может закрыться до пробуждения watch. Проверка и сброс без await.
            self._restored.clear()
            await self._restored.wait()

    async def start(
        self,
        deliver: Callable[[str, str, dict[str, Any], int | None, int | None], Awaitable[None]],
        on_loss: Callable[[], Awaitable[None]],
        on_restore: Callable[[], Awaitable[None]],
    ) -> None:
        self._deliver, self._on_loss, self._on_restore = deliver, on_loss, on_restore
        await self._connect()
        self._restored.set()
        self._watch = asyncio.create_task(self._watch_connection())

    async def _connect(self) -> None:
        self._connection = await aio_pika.connect(self._url, timeout=self._timeout)
        channel = await self._connection.channel()
        await channel.set_qos(prefetch_count=self._settings.prefetch_count)
        self._exchanges = {
            name: await channel.declare_exchange(name, aio_pika.ExchangeType.TOPIC, durable=True)
            for name in LiveExchange
        }
        self._queue = await channel.declare_queue(
            "",
            durable=False,
            exclusive=True,
            auto_delete=True,
            arguments={
                "x-max-length": self._settings.queue_max_messages,
                "x-max-length-bytes": self._settings.queue_max_bytes,
                "x-message-ttl": self._settings.queue_message_ttl_ms,
                "x-overflow": "drop-head",
            },
        )
        await self.bind_controls()
        await self._queue.consume(self._on_message, no_ack=False)
        self._ready.set()

    async def bind_controls(self) -> None:
        assert self._queue is not None
        for name in (LiveExchange.AUTH, LiveExchange.PROJECTS):
            await self._queue.bind(self._exchanges[name], routing_key="control.#")

    async def bind(self, exchange: str, key: str) -> None:
        await self._ready.wait()
        assert self._queue is not None
        await self._queue.bind(self._exchanges[exchange], routing_key=key)

    async def unbind(self, exchange: str, key: str) -> None:
        if not self.ready:
            return
        assert self._queue is not None and self._connection is not None
        connection = self._connection
        try:
            await self._queue.unbind(self._exchanges[exchange], routing_key=key)
        except OSError, aio_pika.AMQPException, ChannelInvalidStateError:
            # При неизвестном исходе unbind пересоздаём только затронутую очередь.
            log.warning("Не удалось снять привязку RabbitMQ")
            await connection.close()

    async def _mark_lost(self) -> None:
        self._restored.clear()
        if self._ready.is_set():
            self._ready.clear()
            if self._on_loss:
                await self._on_loss()

    async def _watch_connection(self) -> None:
        while self._connection is not None:
            # При потере TCP aio-pika завершает channel.closed(), но не connection.closed().
            assert self._queue is not None
            await self._queue.channel.closed()
            await self._mark_lost()
            await self._connection.close()
            while True:
                try:
                    await self._connect()
                    if self._on_restore:
                        await self._on_restore()
                    self._restored.set()
                    break
                except OSError, aio_pika.AMQPException, ChannelInvalidStateError:
                    await self._mark_lost()
                    await self._connection.close()
                    log.warning("Соединение с RabbitMQ потеряно")
                    await asyncio.sleep(self._retry_delay)

    async def _on_message(self, message: AbstractIncomingMessage) -> None:
        async with message.process(requeue=False):
            try:
                event = self.payload(message.body)
            except ValueError, KeyError, TypeError, UnicodeDecodeError:
                log.warning("Получено некорректное live-событие")
                return
            if self._deliver and message.exchange and message.routing_key:
                raw = (message.headers or {}).get(LIVE_REVISION)
                try:
                    revision = int(str(raw)) if raw is not None else None
                    parent = (message.headers or {}).get(PROJECT_REVISION)
                    await self._deliver(
                        message.exchange,
                        message.routing_key,
                        event,
                        revision,
                        int(str(parent)) if parent is not None else None,
                    )
                except Exception:
                    if self._on_loss:
                        await self._on_loss()
                    log.error("Не удалось доставить live-событие")

    @staticmethod
    def payload(body: bytes) -> dict[str, Any]:
        payload = json.loads(body)
        if not isinstance(payload, dict):
            raise ValueError("live payload must be an object")
        event = payload.get("data", payload)
        if not isinstance(event, dict):
            raise ValueError("live payload must be an object")
        kind = payload.get("type")
        if event is not payload and kind in ("incident.created", "incident.updated"):
            incident = event.get("incident")
            if not isinstance(incident, dict):
                raise ValueError("incident notice requires an incident")
            incident = {key: value for key, value in incident.items() if key != "version"}
            if incident.get("description") is None:
                incident.pop("description", None)
            return {
                "type": kind,
                "event_id": payload["message_id"],
                "occurred_at": payload["occurred_at"],
                "project_id": payload["project_id"],
                "incident": incident,
            }
        if event is not payload and isinstance(kind, str) and kind != "investigation.event":
            event = {**event, "type": kind}
            if kind != "inbox.changed" and payload.get("project_id") is not None:
                event["project_id"] = payload["project_id"]
        return event

    async def close(self) -> None:
        self._closed = True
        self._restored.set()
        self._ready.clear()
        try:
            if self._watch is not None:
                self._watch.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await self._watch
        finally:
            if self._connection is not None:
                await self._connection.close()
