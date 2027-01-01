import asyncio
import logging
from functools import partial
from typing import Protocol

type Binding = tuple[str, str]

log = logging.getLogger(__name__)


class BindingClient(Protocol):
    @property
    def ready(self) -> bool: ...
    async def wait_ready(self) -> None: ...
    async def bind(self, exchange: str, key: str) -> None: ...
    async def unbind(self, exchange: str, key: str) -> None: ...


class BindingService:
    """Держит одну привязку RabbitMQ на все локальные подписки с этим ключом."""

    def __init__(self, client: BindingClient, *, unbind_delay: float = 20.0) -> None:
        self._client = client
        self._unbind_delay = unbind_delay
        self._bindings: dict[Binding, int] = {}
        self._pending_unbind: dict[Binding, asyncio.Task[None]] = {}
        self._waiters: set[asyncio.Task[None]] = set()
        self._closed = False
        self._lock = asyncio.Lock()
        self._binding: asyncio.Task[None] | None = None

    async def acquire(self, binding: Binding) -> None:
        while True:
            await self._lock.acquire()
            abandoned = False
            try:
                if self._closed:
                    raise asyncio.CancelledError
                if self._client.ready:
                    pending = self._pending_unbind.pop(binding, None)
                    if pending is not None:
                        pending.cancel()
                    count = self._bindings.get(binding, 0)
                    if count == 0 and pending is None:
                        # Отмена RPC закрывает общий AMQP-канал. При уходе подписчика
                        # завершение запроса и снятие lock остаются за сервисом.
                        self._binding = asyncio.create_task(self._bind_if_ready(binding))
                        try:
                            await asyncio.shield(self._binding)
                        except asyncio.CancelledError:
                            abandoned = True
                            self._binding.add_done_callback(partial(self._abandoned, binding))
                            raise
                        if self._closed or not self._client.ready:
                            continue
                    self._bindings[binding] = count + 1
                    return
            finally:
                if not abandoned:
                    self._binding = None
                    self._lock.release()
            # До restore счётчики относятся к старой очереди. Сам restore берёт этот же lock.
            waiter = asyncio.create_task(self._client.wait_ready())
            self._waiters.add(waiter)
            try:
                await waiter
            finally:
                self._waiters.discard(waiter)

    async def _bind_if_ready(self, binding: Binding) -> None:
        # До старта задачи канал мог закрыться. Новая очередь не пройдёт restore
        # под нашим lock, поэтому при потере канала повтор оставляем acquire.
        if self._client.ready:
            await self._client.bind(*binding)

    def _abandoned(self, binding: Binding, task: asyncio.Future[None]) -> None:
        try:
            if task.cancelled():
                return
            if task.exception() is not None:
                log.warning("Не удалось завершить привязку после отключения клиента")
            elif self._client.ready:
                self._schedule_unbind(binding)
        finally:
            self._binding = None
            self._lock.release()

    async def release(self, binding: Binding) -> None:
        # Счётчики меняются без await. RPC первой привязки идёт только при нуле ссылок.
        count = self._bindings[binding]
        if count == 1:
            del self._bindings[binding]
            self._schedule_unbind(binding)
        else:
            self._bindings[binding] = count - 1

    def _schedule_unbind(self, binding: Binding) -> None:
        if not self._closed:
            self._pending_unbind[binding] = asyncio.create_task(self._delayed_unbind(binding))

    async def restore(self) -> None:
        async with self._lock:
            # release во время восстановления ставит таймер уже для новой очереди.
            active = tuple(self._bindings)
            await self._cancel_pending()
            for binding in active:
                await self._client.bind(*binding)

    async def close(self) -> None:
        self._closed = True
        binding = (self._binding,) if self._binding is not None else ()
        await self._cancel_pending(*self._waiters, *binding)

    async def _cancel_pending(self, *waiters: asyncio.Task[None]) -> None:
        pending = (*waiters, *self._pending_unbind.values())
        self._pending_unbind.clear()
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)

    async def _delayed_unbind(self, binding: Binding) -> None:
        await asyncio.sleep(self._unbind_delay)
        async with self._lock:
            try:
                await self._client.unbind(*binding)
            finally:
                self._pending_unbind.pop(binding, None)
