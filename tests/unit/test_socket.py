import asyncio
import json
from typing import Any
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest

from src.api.events.connection import Client
from src.api.events.dto import ProjectSubscription
from src.api.events.parser import WebSocketCommandParser
from src.api.events.services.socket_service import SocketService
from src.api.events.services.subscription_service import SubscriptionService
from src.core.dragonfly.leases import ConnectionLeases
from src.core.rabbitmq.bindings import BindingService
from src.core.security.dto import Principal


@pytest.mark.case(id="RT-035")
async def test_lost_lease_discards_pending_frames(monkeypatch: pytest.MonkeyPatch) -> None:
    redis = AsyncMock()
    redis.eval.side_effect = [0]
    hub = AsyncMock()
    service = SocketService(hub, AsyncMock(), ConnectionLeases(redis), frozenset())
    client = Client(Principal(uuid4(), uuid4(), "test", 9_999_999_999))
    client.offer({"type": "inbox.changed"})
    monkeypatch.setattr("src.api.events.services.socket_service.asyncio.sleep", AsyncMock())
    await service._maintain(client, "old")
    redis.eval.assert_awaited_once()
    hub.check_permissions.assert_not_awaited()
    assert client.close_code == 4403
    assert client.outgoing.empty()


@pytest.mark.case(id="RT-032")
@pytest.mark.parametrize("blocked", ["bind", "wait"])
@pytest.mark.parametrize("overflow", [False, True])
async def test_disconnect_during_subscribe(blocked: str, overflow: bool) -> None:
    entered = asyncio.Event()
    resume = asyncio.Event()
    broker = Mock(ready=True)

    async def wait() -> None:
        entered.set()
        await resume.wait()

    async def bind(exchange: str, key: str) -> None:
        if blocked == "wait":
            broker.ready = False
        elif exchange == "content.live":
            await wait()

    broker.bind = AsyncMock(side_effect=bind)
    broker.wait_ready = wait
    bindings = BindingService(broker)
    hub = SubscriptionService(bindings, Mock(), Mock())
    principal = Principal(uuid4(), uuid4(), "test", 9_999_999_999)
    leases = AsyncMock()
    auth = AsyncMock()
    auth.authenticate.return_value = principal
    service = SocketService(hub, auth, leases, frozenset({"test"}))
    frames: asyncio.Queue[bytes | None] = asyncio.Queue()
    ws = AsyncMock()
    ws.receive = frames.get
    task = asyncio.create_task(service.serve(ws, "test", "test"))
    try:
        async with asyncio.timeout(2):
            frames.put_nowait(b'{"action":"subscribe","topic":"inbox","subscription_id":"i"}')
            await entered.wait()
            for _ in range(65 if overflow else 1):
                frames.put_nowait(b'{"action":"unsubscribe","subscription_id":"i"}')
            if not overflow:
                frames.put_nowait(None)
            await task
            if overflow:
                ws.close.assert_awaited_once_with(code=1012)
            leases.release.assert_awaited_once()
            ws.send_json.assert_not_awaited()
            assert not (hub._clients or hub._routes or bindings._bindings or bindings._waiters)
            if blocked == "bind":
                resume.set()
                key = ("content.live", f"user.{principal.user_id}")
                await bindings.acquire(key)
                assert broker.bind.await_count == 2
                await bindings.release(key)
    finally:
        resume.set()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await bindings.close()
    assert not bindings._pending_unbind and not bindings._lock.locked()


@pytest.mark.case(id="RT-034")
async def test_full_command_fifo_preserves_order() -> None:
    principal = Principal(uuid4(), uuid4(), "test", 9_999_999_999)
    client = Client(principal)
    entered = asyncio.Event()
    resume = asyncio.Event()
    drained = asyncio.Event()
    seen: list[str] = []

    async def unsubscribe(target: Client, subscription_id: str) -> None:
        if subscription_id == "first":
            entered.set()
            await resume.wait()
        seen.append(subscription_id)
        if len(seen) == 65:
            drained.set()

    hub = Mock(unsubscribe=unsubscribe)
    service = SocketService(hub, Mock(), Mock(), frozenset())
    expected = ["first", *(str(i) for i in range(64))]
    frames = iter(expected)

    async def receive() -> bytes | None:
        subscription_id = next(frames, None)
        if subscription_id is None:
            resume.set()
            await drained.wait()
            return None
        if subscription_id == "0":
            await entered.wait()
        return json.dumps({"action": "unsubscribe", "subscription_id": subscription_id}).encode()

    ws = Mock(receive=receive, close=AsyncMock())
    async with asyncio.timeout(2):
        await service._run(ws, client, "test")
    assert seen == expected
    ws.close.assert_not_awaited()


@pytest.mark.case(id="RT-034")
@pytest.mark.parametrize("code", [4401, 4403])
async def test_revocation_wins_during_overflow(code: int) -> None:
    client = Client(Principal(uuid4(), uuid4(), "test", 9_999_999_999))
    commands: asyncio.Queue[bytes] = asyncio.Queue(64)
    for _ in range(64):
        commands.put_nowait(b"pending")

    async def receive() -> bytes:
        client.close_code = code
        return b"overflow"

    async with asyncio.timeout(2):
        await SocketService._receive(Mock(receive=receive), client, commands)
    assert client.close_code == code
    assert commands.qsize() == 64


@pytest.mark.case(id="RT-010")
def test_frame_limit_and_exact_command_shape():
    project_id = uuid4()
    command = {
        "action": "subscribe",
        "topic": "project",
        "subscription_id": "p",
        "project_id": str(project_id),
    }
    assert WebSocketCommandParser.parse(json.dumps(command).encode()) == ProjectSubscription(
        "p", project_id
    )
    with pytest.raises(ValueError):
        WebSocketCommandParser.parse(b"{" + b" " * 4096 + b"}")
    with pytest.raises(ValueError):
        WebSocketCommandParser.parse(json.dumps({**command, "routing_key": "project.#"}).encode())
    with pytest.raises(ValueError):
        WebSocketCommandParser.parse(json.dumps({**command, "project_id": "*"}).encode())


@pytest.mark.asyncio
@pytest.mark.case(id="RT-017")
async def test_socket_does_not_flush_private_events_after_access_revocation() -> None:
    principal = Principal(uuid4(), uuid4(), "test-token", 9_999_999_999)
    client = Client(principal)
    client.outgoing.put_nowait({"type": "investigation.started"})

    async def revoke_on_accept() -> None:
        client.close_code = 4403

    ws = Mock(
        headers={"origin": "https://app.test"},
        cookies={"access_token": "test-token"},
        accept=revoke_on_accept,
        send_json=AsyncMock(),
        close=AsyncMock(),
    )
    hub: Any = Mock(add=Mock(return_value=client), remove=AsyncMock())
    auth: Any = Mock(authenticate=AsyncMock(return_value=principal))
    leases: Any = Mock(acquire=AsyncMock(return_value=uuid4()), release=AsyncMock())
    service = SocketService(hub, auth, leases, frozenset({"https://app.test"}))
    await service.serve(ws, "https://app.test", "test-token")
    ws.send_json.assert_not_awaited()
    ws.close.assert_awaited_once_with(code=4403)


@pytest.mark.asyncio
@pytest.mark.case(id="RT-017")
async def test_revocation_interrupts_blocked_sender_and_discards_backlog() -> None:
    principal = Principal(uuid4(), uuid4(), "test-token", 9_999_999_999)
    client = Client(principal)
    blocked = asyncio.Event()

    async def send(event: dict[str, Any]) -> None:
        blocked.set()
        await asyncio.Future[None]()

    ws = Mock(
        send_json=AsyncMock(side_effect=send), receive=asyncio.Event().wait, close=AsyncMock()
    )
    service = SocketService(Mock(), Mock(), Mock(), frozenset())
    client.offer({"type": "first"})
    client.offer({"type": "private"})
    async with asyncio.timeout(2):
        task = asyncio.create_task(service._run(ws, client, "test"))
        await blocked.wait()
        client.close_code = 4403
        client.close_code = 1012
        await task
    assert client.outgoing.empty()
    assert ws.send_json.await_count == 1
    ws.close.assert_awaited_once_with(code=4403)
