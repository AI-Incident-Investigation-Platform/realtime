"""Per-replica socket subscriptions and live event routing."""

import asyncio
import time
from collections.abc import AsyncIterator
from itertools import batched
from typing import Any, Protocol
from uuid import UUID
from weakref import WeakValueDictionary

from src.api.events.connection import Client, Subscription
from src.api.events.dto import InvestigationSubscription, ProjectSubscription, SubscribeCommand
from src.api.events.enums import Topic
from src.core.dragonfly.leases import ConnectionLeases
from src.core.rabbitmq.bindings import Binding, BindingService
from src.core.rabbitmq.enums import LiveExchange
from src.core.security.dto import Principal


class Access(Protocol):
    async def require(
        self, principal: Principal, project_id: UUID, permission: str
    ) -> frozenset[str]:
        """Check the live session and permission together; return this grant's rights."""
        ...

    async def live(self, principal: Principal) -> bool: ...


class History(Protocol):
    async def project(self, investigation_id: UUID, token: str) -> UUID: ...
    def pages_after(
        self, investigation_id: UUID, after_sequence: int, token: str
    ) -> AsyncIterator[list[dict[str, Any]]]: ...


class SubscriptionService:
    """Управляет подписками и доставкой событий локальным WebSocket-клиентам."""

    def __init__(
        self,
        bindings: BindingService,
        access: Access,
        history: History,
        leases: ConnectionLeases | None = None,
    ) -> None:
        self._leases = leases
        self._bindings = bindings
        self._access = access
        self._history = history
        self._clients: set[Client] = set()
        self._routes: dict[str, set[Subscription]] = {}
        self._deliveries: WeakValueDictionary[Binding, asyncio.Lock] = WeakValueDictionary()

    def add(self, principal: Principal) -> Client:
        client = Client(principal)
        self._clients.add(client)
        return client

    async def remove(self, client: Client) -> None:
        for subscription_id in list(client.subscriptions):
            await self.unsubscribe(client, subscription_id)
        self._clients.discard(client)

    def disconnect_clients(self) -> None:
        for client in tuple(self._clients):
            client.close_code = 1012

    async def subscribe(self, client: Client, command: SubscribeCommand) -> None:
        subscription_id = command.subscription_id
        if subscription_id in client.subscriptions or len(client.subscriptions) >= 10:
            raise ValueError("subscription limit or duplicate id")
        bindings: tuple[Binding, ...]
        investigation_id: UUID | None = None
        project_id: UUID | None = None
        after = 0
        if isinstance(command, InvestigationSubscription):
            topic = Topic.INVESTIGATION
            investigation_id = command.investigation_id
            after = command.after_sequence
            project_id = await self._history.project(investigation_id, client.principal.token)
            await self._access.require(client.principal, project_id, "report.read")
            bindings = (
                (LiveExchange.INCIDENTS, f"project.{project_id}.investigation.{investigation_id}"),
            )
        elif isinstance(command, ProjectSubscription):
            topic = Topic.PROJECT
            project_id = command.project_id
            await self._access.require(client.principal, project_id, "project.read")
            root = f"project.{project_id}"
            routes = (root, f"{root}.#")
            bindings = tuple(
                (exchange, key)
                for exchange in (LiveExchange.INCIDENTS, LiveExchange.CONTENT)
                for key in routes
            )
        else:
            topic = Topic.INBOX
            user_key = f"user.{client.principal.user_id}"
            bindings = tuple(
                (exchange, user_key)
                for exchange in (LiveExchange.NOTIFICATIONS, LiveExchange.CONTENT)
            )
        sub = Subscription(
            client,
            subscription_id,
            topic,
            project_id,
            investigation_id,
            bindings,
            catching_up=topic == Topic.INVESTIGATION,
            last_sequence=after,
        )
        client.subscriptions[subscription_id] = sub
        # Первый binding — точный ключ; у проекта он же корень для потомков.
        self._routes.setdefault(bindings[0][1], set()).add(sub)
        bound: list[Binding] = []
        try:
            for binding in bindings:
                await self._bindings.acquire(binding)
                bound.append(binding)
            if self._leases is not None:
                sub.revision = await self._leases.revision(sub.route)
            if investigation_id is not None:
                assert project_id is not None
                async for page in self._history.pages_after(
                    investigation_id, after, client.principal.token
                ):
                    if client.close_code is not None:
                        raise PermissionError("access revoked during replay")
                    await self._access.require(client.principal, project_id, "report.read")
                    await self._replay_events(sub, page)
                await self._replay_buffered(sub)
                await self._offer_replay(
                    client,
                    {
                        "type": "subscription.ack",
                        "subscription_id": subscription_id,
                        "investigation_id": str(investigation_id),
                        "last_sequence": sub.last_sequence,
                    },
                )
                # Корректно доставляем события, пришедшие, пока ACK ждал места в очереди.
                await self._replay_buffered(sub)
                sub.catching_up = False
            else:
                client.offer({"type": "subscription.ack", "subscription_id": subscription_id})
        except BaseException:
            self._detach(sub)
            await self._release(bound)
            raise

    async def _replay_buffered(self, sub: Subscription) -> None:
        while sub.buffered:
            events = sorted(sub.buffered, key=lambda event: event["sequence"])
            sub.buffered.clear()
            await self._replay_events(sub, events)

    async def _replay_events(self, sub: Subscription, events: list[dict[str, Any]]) -> None:
        for event in events:
            sequence = event["sequence"]
            if sequence <= sub.last_sequence:
                continue
            if sequence != sub.last_sequence + 1:
                raise ValueError("replay gap")
            await self._offer_replay(sub.client, event)
            sub.last_sequence = sequence

    @staticmethod
    async def _offer_replay(client: Client, event: dict[str, Any]) -> None:
        if client.close_code is not None:
            raise PermissionError("connection closed during replay")
        try:
            async with asyncio.timeout(2):
                await client.outgoing.put(event)
        except (TimeoutError, asyncio.QueueShutDown) as exc:
            if client.close_code is None:
                client.close_code = 1012
            raise PermissionError("connection stalled during replay") from exc

    async def unsubscribe(self, client: Client, subscription_id: str) -> None:
        sub = client.subscriptions.get(subscription_id)
        if sub is None:
            return
        self._detach(sub)
        await self._release(sub.bindings)

    async def _release(self, bindings: list[Binding] | tuple[Binding, ...]) -> None:
        # release меняет только локальные счётчики без переключения задачи.
        for binding in bindings:
            await self._bindings.release(binding)

    def _detach(self, sub: Subscription) -> None:
        del sub.client.subscriptions[sub.subscription_id]
        route = sub.bindings[0][1]
        subscribers = self._routes[route]
        subscribers.remove(sub)
        if not subscribers:
            del self._routes[route]

    async def deliver(
        self,
        exchange: str,
        key: str,
        event: dict[str, Any],
        revision: int | None = None,
        project_revision: int | None = None,
    ) -> None:
        if key.startswith("control."):
            await self._control(key, event)
            return
        targets = list(self._routes.get(key, ()))
        parts = key.split(".", 2)
        if len(parts) == 3 and parts[0] == "project":
            targets.extend(self._routes.get(f"project.{parts[1]}", ()))
        if not targets:
            return
        # RabbitMQ вызывает обработчики параллельно, но sequence внутри маршрута строгий.
        async with self._deliveries.setdefault((exchange, key), asyncio.Lock()):
            for sub in targets:
                if not sub.attached or sub.client.close_code is not None:
                    continue
                current = revision if key == sub.route else project_revision
                if current is not None and sub.revision is not None:
                    if current != sub.revision + 1 and not sub.catching_up:
                        sub.reconcile(current)
                    else:
                        sub.revision = current
            for batch in batched(targets, 8, strict=False):
                if len(batch) == 1:
                    await self._deliver_one(batch[0], exchange, key, event)
                else:
                    async with asyncio.TaskGroup() as group:
                        for sub in batch:
                            group.create_task(self._deliver_one(sub, exchange, key, event))

    async def _deliver_one(
        self, sub: Subscription, exchange: str, key: str, event: dict[str, Any]
    ) -> None:
        client = sub.client
        if (
            client.close_code is not None
            or not sub.attached
            or not any(
                name == exchange and self._matches(pattern, key) for name, pattern in sub.bindings
            )
        ):
            return
        if sub.project_id is None:
            if not await self._access.live(client.principal):
                await self._deny(sub)
                return
        else:
            permission = "report.read" if sub.investigation_id else "project.read"
            try:
                rights = await self._access.require(client.principal, sub.project_id, permission)
            except PermissionError:
                await self._deny(sub)
                return
            if (
                sub.topic == Topic.PROJECT
                and exchange == LiveExchange.INCIDENTS
                and "report.read" not in rights
                and (
                    key.startswith(f"project.{sub.project_id}.investigation.")
                    or event.get("type") not in {"incident.created", "incident.updated"}
                )
            ):
                return
        if client.close_code is not None or not sub.attached:
            return
        if sub.catching_up:
            if len(sub.buffered) >= 64:
                client.offer({"type": "resync_required", "reason": "overflow"})
                client.close_code = 1012
            else:
                sub.buffered.append(event)
            return
        if sub.investigation_id is not None:
            seq = event.get("sequence")
            if type(seq) is not int or seq <= sub.last_sequence:
                return
            if seq != sub.last_sequence + 1:
                client.offer({"type": "resync_required", "reason": "overflow"})
                client.close_code = 1012
                return
            sub.last_sequence = seq
        client.offer(event)

    async def _deny(self, sub: Subscription) -> None:
        # Отказ для снятой подписки может означать отзыв всей сессии.
        if sub.attached or not await self._access.live(sub.client.principal):
            sub.client.close_code = 4403

    async def _control(self, key: str, event: dict[str, Any]) -> None:
        data = event.get("data", event)
        for client in tuple(self._clients):
            if key == "control.session.revoked" and str(client.principal.session_id) == str(
                data.get("session_id")
            ):
                client.close_code = 4403
            elif key in ("control.member.removed", "control.role.changed"):
                project_id = str(data.get("project_id"))
                user_id = str(data.get("user_id"))
                if any(
                    str(sub.project_id) == project_id for sub in client.subscriptions.values()
                ) and user_id == str(client.principal.user_id):
                    client.close_code = 4403
            elif key == "control.project.deleting":
                project_id = str(data.get("project_id"))
                if any(str(sub.project_id) == project_id for sub in client.subscriptions.values()):
                    client.close_code = 4403

    async def broker_lost(self) -> None:
        for client in tuple(self._clients):
            client.offer({"type": "resync_required", "reason": "broker_lost"})
            client.close_code = 1012

    async def check_permissions(self, target: Client | None = None) -> None:
        for client in (target,) if target is not None else tuple(self._clients):
            if client.close_code is not None:
                continue
            if client.principal.expires_at <= time.time():
                client.close_code = 4401
                continue
            # require проверяет и сессию. Права действуют только для этой сверки клиента.
            grants: dict[UUID, frozenset[str]] = {}
            check_session = False
            for sub in tuple(client.subscriptions.values()):
                if sub.project_id is None or not sub.attached:
                    continue
                permission = "report.read" if sub.investigation_id else "project.read"
                if sub.project_id not in grants:
                    try:
                        grants[sub.project_id] = await self._access.require(
                            client.principal, sub.project_id, permission
                        )
                    except PermissionError:
                        if not sub.attached:
                            check_session = True
                            continue
                        client.close_code = 4403
                        break
                if sub.attached and permission not in grants[sub.project_id]:
                    client.close_code = 4403
                    break
            if (
                (not grants or check_session)
                and client.close_code is None
                and not await self._access.live(client.principal)
            ):
                client.close_code = 4403

    @staticmethod
    def _matches(pattern: str, key: str) -> bool:
        return key == pattern or (pattern.endswith(".#") and key.startswith(pattern[:-1]))
