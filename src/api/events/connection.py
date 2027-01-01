import asyncio
from dataclasses import dataclass, field
from typing import Any
from uuid import UUID

from src.api.events.enums import Topic
from src.core.rabbitmq.bindings import Binding
from src.core.security.dto import Principal


@dataclass(eq=False, slots=True)
class Client:
    principal: Principal
    outgoing: asyncio.Queue[dict[str, Any]] = field(default_factory=lambda: asyncio.Queue(64))
    subscriptions: dict[str, Subscription] = field(default_factory=dict)
    closing: asyncio.Future[None] = field(
        default_factory=lambda: asyncio.get_running_loop().create_future(), init=False
    )
    _close_code: int | None = None

    @property
    def close_code(self) -> int | None:
        return self._close_code

    @close_code.setter
    def close_code(self, code: int) -> None:
        if self._close_code in {4401, 4403}:
            return
        self._close_code = code
        if not self.closing.done():
            self.closing.set_result(None)
        self.outgoing.shutdown(immediate=code in {4401, 4403})

    def offer(self, event: dict[str, Any]) -> None:
        if self.closing.done():
            return
        try:
            self.outgoing.put_nowait(event)
        except asyncio.QueueFull:
            self.close_code = 1012


@dataclass(eq=False, slots=True)
class Subscription:
    client: Client
    subscription_id: str
    topic: Topic
    project_id: UUID | None
    investigation_id: UUID | None
    bindings: tuple[Binding, ...]
    catching_up: bool = False
    buffered: list[dict[str, Any]] = field(default_factory=list)
    last_sequence: int = 0
    revision: int | None = None
    stalled_at: int | None = None

    @property
    def attached(self) -> bool:
        return self.client.subscriptions.get(self.subscription_id) is self

    @property
    def route(self) -> str:
        return self.bindings[0][1]

    def observe_marker(self, revision: int) -> None:
        """Маркер опережает публикацию. Проверяем, продвинулась ли доставка за цикл."""
        if self.revision is None or self.revision == revision:
            self.stalled_at = None
        elif self.stalled_at == self.revision:
            self.reconcile(revision)
        else:
            self.stalled_at = self.revision

    def reconcile(self, revision: int) -> None:
        self.stalled_at = None
        if self.revision != revision:
            self.revision = revision
            self.client.offer({"type": "resync_required", "reason": "gap"})
            if self.investigation_id is not None:
                self.client.close_code = 1012
