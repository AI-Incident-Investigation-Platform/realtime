import asyncio
from typing import Protocol

type Binding = tuple[str, str]


class BindingClient(Protocol):
    async def bind(self, exchange: str, key: str) -> None: ...
    async def unbind(self, exchange: str, key: str) -> None: ...


class BindingService:
    """Держит одну привязку RabbitMQ на все локальные подписки с этим ключом."""

    def __init__(self, client: BindingClient, *, unbind_delay: float = 20.0) -> None:
        self._client = client
        self._unbind_delay = unbind_delay
        self._bindings: dict[Binding, int] = {}
        self._pending_unbind: dict[Binding, asyncio.Task[None]] = {}
        self._lock = asyncio.Lock()

    async def acquire(self, binding: Binding) -> None:
        async with self._lock:
            pending = self._pending_unbind.pop(binding, None)
            if pending is not None:
                pending.cancel()
            count = self._bindings.get(binding, 0)
            if count == 0 and pending is None:
                await self._client.bind(*binding)
            self._bindings[binding] = count + 1

    async def release(self, binding: Binding) -> None:
        async with self._lock:
            count = self._bindings[binding]
            if count == 1:
                del self._bindings[binding]
                self._pending_unbind[binding] = asyncio.create_task(self._delayed_unbind(binding))
            else:
                self._bindings[binding] = count - 1

    async def restore(self) -> None:
        async with self._lock:
            for binding in self._bindings:
                await self._client.bind(*binding)
            # На новой очереди отложенных привязок уже нет.
            await self.close()

    async def close(self) -> None:
        pending = tuple(self._pending_unbind.values())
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
