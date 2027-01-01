import asyncio
from unittest.mock import AsyncMock, Mock, call

import pytest
from aio_pika.exceptions import ChannelInvalidStateError

from src.core.rabbitmq.bindings import BindingService
from src.core.rabbitmq.client import LiveBroker


@pytest.mark.case(id="RT-031")
@pytest.mark.parametrize("cancel", [True, False])
async def test_first_bind_does_not_cross_queue_loss(cancel: bool) -> None:
    lost = asyncio.Event()
    restored = asyncio.Event()
    broker = Mock(ready=True, wait_ready=restored.wait, bind=AsyncMock())
    bindings = BindingService(broker)
    key = ("notifications.live", "user.test")

    def lose_channel() -> None:
        broker.ready = False
        if cancel:
            owner.cancel()
        lost.set()

    async def acquire() -> None:
        # Callback стоит в очереди перед первым шагом дочерней задачи bind.
        asyncio.get_running_loop().call_soon(lose_channel)
        await bindings.acquire(key)

    owner = asyncio.create_task(acquire())
    try:
        async with asyncio.timeout(2):
            await lost.wait()
            await bindings.restore()
            broker.bind.assert_not_awaited()
            assert not bindings._bindings and not bindings._pending_unbind
            broker.ready = True
            restored.set()
            if cancel:
                with pytest.raises(asyncio.CancelledError):
                    await owner
                broker.bind.assert_not_awaited()
            else:
                await owner
                broker.bind.assert_awaited_once_with(*key)
                assert bindings._bindings == {key: 1}
                await bindings.release(key)
    finally:
        owner.cancel()
        await asyncio.gather(owner, return_exceptions=True)
        await bindings.close()


@pytest.mark.case(id="RT-032")
@pytest.mark.parametrize("finish", ["close", "success", "failure"])
async def test_abandoned_first_binding(finish: str) -> None:
    entered = asyncio.Event()
    resume = asyncio.Event()
    key = ("notifications.live", "user.test")

    async def bind(*args):
        entered.set()
        await resume.wait()
        if finish == "failure":
            raise OSError

    unbound = asyncio.Event()
    broker = Mock(ready=True, bind=bind, unbind=AsyncMock(side_effect=lambda *args: unbound.set()))
    bindings = BindingService(broker, unbind_delay=0)
    owner = asyncio.create_task(bindings.acquire(key))
    try:
        async with asyncio.timeout(2):
            await entered.wait()
            owner.cancel()
            with pytest.raises(asyncio.CancelledError):
                await owner
            assert bindings._binding is not None and not bindings._binding.done()
            if finish == "close":
                await bindings.close()
            else:
                resume.set()
                async with bindings._lock:
                    assert bindings._binding is None
                if finish == "success":
                    await unbound.wait()
                    broker.unbind.assert_awaited_once_with(*key)
            if finish != "success":
                broker.unbind.assert_not_awaited()
    finally:
        await bindings.close()
        await asyncio.gather(owner, return_exceptions=True)
    assert not bindings._lock.locked() and bindings._binding is None
    assert not bindings._bindings and not bindings._pending_unbind


@pytest.mark.case(id="RT-032")
@pytest.mark.parametrize("operation", ["restore", "unbind"])
async def test_release_during_rpc(operation: str) -> None:
    broker = Mock(ready=True, bind=AsyncMock(), unbind=AsyncMock())
    bindings = BindingService(broker, unbind_delay=0)
    entered = asyncio.Event()
    resume = asyncio.Event()
    active = ("notifications.live", "user.active")
    other = ("notifications.live", "user.other")

    async def hold(*args):
        entered.set()
        await resume.wait()

    await bindings.acquire(active)
    await bindings.acquire(other)
    if operation == "restore":
        broker.bind.side_effect = hold
        task = asyncio.create_task(bindings.restore())
    else:
        broker.unbind.side_effect = hold
        await bindings.release(other)
        task = bindings._pending_unbind[other]
    try:
        async with asyncio.timeout(2):
            await entered.wait()
            await bindings.release(active)
            assert active not in bindings._bindings
            timer = bindings._pending_unbind[active]
            resume.set()
            await task
            await timer
            broker.unbind.assert_any_await(*active)
    finally:
        resume.set()
        await asyncio.gather(task, return_exceptions=True)
        await bindings.close()


@pytest.mark.case(id="RT-023")
async def test_restore_drops_pending_unbinds_from_the_previous_queue() -> None:
    client = Mock(bind=AsyncMock(), unbind=AsyncMock())
    bindings = BindingService(client, unbind_delay=60)
    active = ("incidents.live", "project.active")
    pending = ("incidents.live", "project.pending")

    try:
        await bindings.acquire(active)
        await bindings.acquire(pending)
        await bindings.release(pending)
        await bindings.restore()
        await bindings.acquire(pending)
    finally:
        await bindings.close()

    assert client.bind.await_args_list == [
        call(*active),
        call(*pending),
        call(*active),
        call(*pending),
    ]
    client.unbind.assert_not_awaited()


@pytest.mark.case(id="RT-029")
@pytest.mark.parametrize("failure", [ChannelInvalidStateError, OSError])
async def test_reconnect_retries_interrupted_restore(monkeypatch, failure) -> None:
    disconnected = asyncio.Event()
    restored = asyncio.Event()
    connections: list[AsyncMock] = []
    queues: list[AsyncMock] = []
    key = ("notifications.live", "user.test")

    async def connect(*args, **kwargs):
        if len(connections) == 2:
            assert not broker.ready
            connections[-1].close.assert_awaited_once()
        queue = AsyncMock()
        channel = AsyncMock()
        channel.declare_queue.return_value = queue
        connection = AsyncMock()
        connection.channel.return_value = channel
        connection.closed = disconnected.wait if not connections else asyncio.Event().wait
        queue.channel.closed = connection.closed
        queue.channel.is_closed = False
        queues.append(queue)
        connections.append(connection)
        return connection

    monkeypatch.setattr("aio_pika.connect", connect)
    broker = LiveBroker("amqp://unused", retry_delay=0)
    bindings = BindingService(broker)
    lost = AsyncMock()

    async def restore():
        if len(connections) == 2:
            queues[-1].bind.side_effect = failure()
        await bindings.restore()
        restored.set()

    try:
        await broker.start(AsyncMock(), lost, restore)
        await bindings.acquire(key)
        disconnected.set()
        async with asyncio.timeout(2):
            await restored.wait()
        assert broker.ready
        assert lost.await_count == 2
        assert len(connections) == 3
        assert queues[-1].bind.await_args.kwargs["routing_key"] == key[1]
    finally:
        await bindings.close()
        await broker.close()


@pytest.mark.case(id="RT-030")
@pytest.mark.parametrize("transport_closed", [True, False])
async def test_transport_loss_during_unbind(monkeypatch, transport_closed: bool) -> None:
    disconnected = asyncio.Event()
    restored = asyncio.Event()
    first, second = AsyncMock(), AsyncMock()
    for connection, closed in ((first, disconnected), (second, asyncio.Event())):
        connection.closed = asyncio.Event().wait
        channel = connection.channel.return_value.declare_queue.return_value.channel
        channel.closed = closed.wait
        channel.is_closed = False
    first.close.side_effect = disconnected.set
    monkeypatch.setattr("aio_pika.connect", AsyncMock(side_effect=[first, second]))
    broker = LiveBroker("amqp://unused")
    bindings = BindingService(broker, unbind_delay=0)
    key = ("notifications.live", "user.test")
    lost = AsyncMock()

    async def interrupt(*args, **kwargs):
        if transport_closed:
            disconnected.set()
        raise OSError

    async def restore():
        await bindings.restore()
        restored.set()

    first.channel.return_value.declare_queue.return_value.unbind.side_effect = interrupt
    try:
        await broker.start(AsyncMock(), lost, restore)
        await bindings.acquire(key)
        await bindings.release(key)
        async with asyncio.timeout(2):
            await bindings._pending_unbind[key]
            await restored.wait()
        assert not bindings._pending_unbind and broker.ready
        lost.assert_awaited_once()
        assert first.close.await_count >= 1
    finally:
        await bindings.close()
        await broker.close()


@pytest.mark.case(id="RT-031")
@pytest.mark.parametrize("pending", [True, False])
async def test_reuse_waits_for_restored_queue(pending: bool) -> None:
    ready = asyncio.Event()
    client = Mock(ready=True, wait_ready=ready.wait, bind=AsyncMock(), unbind=AsyncMock())
    bindings = BindingService(client)
    key = ("notifications.live", "user.test")
    entered = asyncio.Event()

    async def subscribe() -> None:
        entered.set()
        await bindings.acquire(key)

    await bindings.acquire(key)
    if pending:
        await bindings.release(key)
    client.ready = False
    task = asyncio.create_task(subscribe())
    try:
        async with asyncio.timeout(2):
            await entered.wait()
            assert not task.done()
            await bindings.restore()
            client.ready = True
            ready.set()
            await task
        assert client.bind.await_args_list == [call(*key), call(*key)]
        client.unbind.assert_not_awaited()
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await bindings.close()


@pytest.mark.case(id="RT-031")
@pytest.mark.parametrize("pending", [True, False])
async def test_closed_channel_before_watch_runs(monkeypatch, pending: bool) -> None:
    connections = [AsyncMock() for _ in range(3)]
    channels = [c.channel.return_value.declare_queue.return_value.channel for c in connections]
    signals = [asyncio.Event() for _ in channels]
    for channel, signal in zip(channels, signals, strict=True):
        channel.is_closed = False
        channel.closed = signal.wait
    monkeypatch.setattr("aio_pika.connect", AsyncMock(side_effect=connections))
    broker = LiveBroker("amqp://unused")
    bindings = BindingService(broker)
    key = ("notifications.live", "user.test")
    restored = asyncio.Event()

    async def restore():
        await bindings.restore()
        restored.set()

    async def subscribe(entered: asyncio.Event) -> None:
        entered.set()
        await bindings.acquire(key)

    try:
        await broker.start(AsyncMock(), AsyncMock(), restore)
        await bindings.acquire(key)
        async with asyncio.timeout(2):
            for index in range(2):
                if pending:
                    await bindings.release(key)
                channels[index].is_closed = True
                entered = asyncio.Event()
                task = asyncio.create_task(subscribe(entered))
                try:
                    await entered.wait()
                    assert not task.done() and not broker.ready
                    assert not bindings._lock.locked()
                    restored.clear()
                    signals[index].set()
                    await restored.wait()
                    await task
                    assert broker.ready
                    queue = connections[index + 1].channel.return_value.declare_queue.return_value
                    assert queue.bind.await_args.kwargs["routing_key"] == key[1]
                finally:
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
    finally:
        await bindings.close()
        await broker.close()


@pytest.mark.case(id="RT-032")
@pytest.mark.parametrize("owner", ["bindings", "broker"])
async def test_shutdown_cancels_waiting_acquire(monkeypatch, owner: str) -> None:
    broker = LiveBroker("amqp://unused")
    bindings = BindingService(broker)
    entered = asyncio.Event()
    wait_ready = broker.wait_ready
    key = ("notifications.live", "user.test")

    async def wait():
        entered.set()
        await wait_ready()

    monkeypatch.setattr(broker, "wait_ready", wait)
    task = asyncio.create_task(bindings.acquire(key))
    try:
        await entered.wait()
        assert not task.done()
        if owner == "bindings":
            await bindings.close()
        else:
            await broker.close()
        with pytest.raises(asyncio.CancelledError):
            async with asyncio.timeout(1):
                await task
        with pytest.raises(asyncio.CancelledError):
            async with asyncio.timeout(1):
                await bindings.acquire(key)
        assert not bindings._waiters
        assert not broker.ready and not bindings._bindings and not bindings._pending_unbind
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await bindings.close()
        await broker.close()
