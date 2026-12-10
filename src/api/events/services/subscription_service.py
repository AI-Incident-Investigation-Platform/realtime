"""Per-replica socket subscriptions and live event routing."""

import asyncio
import time
from collections.abc import AsyncIterator
from typing import Any, Protocol
from uuid import UUID

from src.api.events.connection import Client, Subscription
from src.api.events.dto import InvestigationSubscription, ProjectSubscription, SubscribeCommand
from src.api.events.enums import Topic
from src.core.rabbitmq.bindings import Binding, BindingService
from src.core.rabbitmq.enums import LiveExchange
from src.core.security.dto import Principal


class Access(Protocol):
    async def require(self, principal: Principal, project_id: UUID, permission: str) -> None: ...
    async def live(self, principal: Principal) -> bool: ...


class History(Protocol):
    async def project(self, investigation_id: UUID, token: str) -> UUID: ...
    def pages_after(
        self, investigation_id: UUID, after_sequence: int, token: str
    ) -> AsyncIterator[list[dict[str, Any]]]: ...


class SubscriptionService:
    """Управляет подписками и доставкой событий локальным WebSocket-клиентам."""

    def __init__(self, bindings: BindingService, access: Access, history: History) -> None:
        self._bindings = bindings
        self._access = access
        self._history = history
        self._clients: set[Client] = set()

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
            bindings = tuple(
                (exchange, key)
                for exchange in (LiveExchange.INCIDENTS, LiveExchange.CONTENT)
                for key in (f"project.{project_id}", f"project.{project_id}.#")
            )
        else:
            topic = Topic.INBOX
            bindings = tuple(
                (exchange, f"user.{client.principal.user_id}")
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
        bound: list[Binding] = []
        try:
            for binding in bindings:
                await self._bindings.acquire(binding)
                bound.append(binding)
            if investigation_id is not None:
                assert project_id is not None
                async for page in self._history.pages_after(
                    investigation_id, after, client.principal.token
                ):
                    if client.close_code is not None or not await self._access.live(
                        client.principal
                    ):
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
            sub.bindings = tuple(bound)
            await self.unsubscribe(client, subscription_id)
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
        except TimeoutError as exc:
            if client.close_code is None:
                client.close_code = 1012
            raise PermissionError("connection stalled during replay") from exc

    async def unsubscribe(self, client: Client, subscription_id: str) -> None:
        sub = client.subscriptions.pop(subscription_id, None)
        if sub is None:
            return
        for binding in sub.bindings:
            await self._bindings.release(binding)

    async def deliver(self, exchange: str, key: str, event: dict[str, Any]) -> None:
        if key.startswith("control."):
            await self._control(key, event)
            return
        for client in tuple(self._clients):
            if client.close_code is not None:
                continue
            for sub in tuple(client.subscriptions.values()):
                if not any(
                    name == exchange and self._matches(pattern, key)
                    for name, pattern in sub.bindings
                ):
                    continue
                if not await self._access.live(client.principal):
                    client.close_code = 4403
                    break
                if sub.project_id is not None:
                    permission = "report.read" if sub.investigation_id else "project.read"
                    try:
                        await self._access.require(client.principal, sub.project_id, permission)
                    except PermissionError:
                        client.close_code = 4403
                        break
                    if (
                        sub.topic == Topic.PROJECT
                        and exchange == LiveExchange.INCIDENTS
                        and (
                            key.startswith(f"project.{sub.project_id}.investigation.")
                            or event.get("type") not in {"incident.created", "incident.updated"}
                        )
                    ):
                        try:
                            await self._access.require(
                                client.principal, sub.project_id, "report.read"
                            )
                        except PermissionError:
                            continue
                if sub.catching_up:
                    if len(sub.buffered) >= 64:
                        client.offer({"type": "resync_required", "reason": "overflow"})
                        client.close_code = 1012
                    else:
                        sub.buffered.append(event)
                elif sub.investigation_id is not None:
                    seq = event.get("sequence")
                    if type(seq) is not int or seq <= sub.last_sequence:
                        continue
                    if seq != sub.last_sequence + 1:
                        client.offer({"type": "resync_required", "reason": "overflow"})
                        client.close_code = 1012
                    else:
                        sub.last_sequence = seq
                        client.offer(event)
                else:
                    client.offer(event)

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

    async def check_permissions(self, target: Client | None = None) -> None:
        for client in (target,) if target is not None else tuple(self._clients):
            if client.close_code is not None:
                continue
            if client.principal.expires_at <= time.time():
                client.close_code = 4401
            elif not await self._access.live(client.principal):
                client.close_code = 4403
            else:
                for sub in client.subscriptions.values():
                    if sub.project_id is not None:
                        try:
                            await self._access.require(
                                client.principal,
                                sub.project_id,
                                "report.read" if sub.investigation_id else "project.read",
                            )
                        except PermissionError:
                            client.close_code = 4403
                            break

    @staticmethod
    def _matches(pattern: str, key: str) -> bool:
        return key == pattern or (pattern.endswith(".#") and key.startswith(pattern[:-1]))
