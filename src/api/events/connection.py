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
    close_code: int | None = None

    def offer(self, event: dict[str, Any]) -> None:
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
