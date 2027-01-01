import asyncio
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest

from src.api.events.dto import InboxSubscription, InvestigationSubscription, ProjectSubscription
from src.api.events.services.socket_service import SocketService
from src.api.events.services.subscription_service import SubscriptionService
from src.core.config import cfg
from src.core.rabbitmq.bindings import BindingService
from src.core.security.dto import Principal


class Broker:
    ready = True

    async def wait_ready(self) -> None:
        raise AssertionError("broker is already ready")

    def __init__(self):
        self.binds = []
        self.unbinds = []
        self.on_bind = None

    async def bind(self, exchange, key):
        self.binds.append((exchange, key))
        if self.on_bind:
            await self.on_bind()

    async def unbind(self, exchange, key):
        self.unbinds.append((exchange, key))


class Access:
    def __init__(self):
        self.allowed = True
        self.report_allowed = True

    async def require(self, principal, project_id, permission):
        if not self.allowed or (permission == "report.read" and not self.report_allowed):
            raise PermissionError
        return frozenset(
            {"project.read", "report.read"} if self.report_allowed else {"project.read"}
        )

    async def live(self, principal):
        return self.allowed


class History:
    def __init__(self, project_id):
        self.project_id = project_id
        self.events = []

    async def project(self, investigation_id, token):
        return self.project_id

    async def pages_after(self, investigation_id, after_sequence, token):
        await asyncio.sleep(0)
        yield [event for event in self.events if event["sequence"] > after_sequence]


@pytest.fixture
def setup():
    project_id = uuid4()
    broker = Broker()
    access = Access()
    history = History(project_id)
    hub = SubscriptionService(BindingService(broker, unbind_delay=0), access, history)
    principal = Principal(uuid4(), uuid4(), "token", 9999999999)
    return hub, broker, access, history, principal


@pytest.mark.asyncio
@pytest.mark.case(id="RT-026")
@pytest.mark.parametrize("size", [1, 3, 10])
async def test_permission_checks_share_only_one_cycle(setup, monkeypatch, size):
    hub, _, access, history, principal = setup
    require = AsyncMock(wraps=access.require)
    live = AsyncMock(wraps=access.live)
    monkeypatch.setattr(access, "require", require)
    monkeypatch.setattr(access, "live", live)
    client = hub.add(principal)
    await hub.check_permissions(client)
    live.assert_awaited_once_with(principal)
    live.reset_mock()
    for index in range(size):
        await hub.subscribe(client, InvestigationSubscription(str(index), uuid4(), 0))
    assert require.await_count == 2 * size
    live.assert_not_awaited()
    require.reset_mock()
    await hub.check_permissions(client)
    require.assert_awaited_once_with(principal, history.project_id, "report.read")
    live.assert_not_awaited()
    access.report_allowed = False
    await hub.check_permissions(client)
    assert client.close_code == 4403
    assert require.await_count == 2
    await hub.remove(client)


@pytest.mark.asyncio
@pytest.mark.case(id="RT-026")
async def test_project_grant_must_cover_both_topics(setup):
    hub, _, access, history, principal = setup
    client = hub.add(principal)
    await hub.subscribe(client, ProjectSubscription("p", history.project_id))
    await hub.subscribe(client, InvestigationSubscription("i", uuid4(), 0))
    access.report_allowed = False
    await hub.check_permissions(client)
    assert client.close_code == 4403
    assert client.outgoing.empty()
    await hub.remove(client)


@pytest.mark.asyncio
@pytest.mark.case(id="RT-025")
@pytest.mark.parametrize("case", ["delayed", "lost", "replaced", "revoked"])
async def test_renewal_allows_in_flight_delivery(setup, monkeypatch, case):
    hub, _, access, _, principal = setup
    client = hub.add(principal)
    await hub.subscribe(client, InboxSubscription("i"))
    assert client.outgoing.get_nowait()["type"] == "subscription.ack"
    sub = client.subscriptions["i"]
    sub.revision = 0
    monkeypatch.setattr(cfg.socket, "lease_check_interval", 0.001)

    renewed = asyncio.Event()

    class Leases:
        calls = 0

        async def renew_and_read(self, session, connection, routes):
            self.calls += 1
            if self.calls == 3:
                renewed.set()
                await asyncio.Future()
            if self.calls == 2:
                assert client.outgoing.empty()
                if case == "delayed":
                    await hub.deliver(
                        "notifications.live", sub.route, {"type": "inbox.changed"}, revision=1
                    )
                elif case == "replaced":
                    await hub.unsubscribe(client, "i")
                    await hub.subscribe(client, InboxSubscription("i"))
                    assert client.outgoing.get_nowait()["type"] == "subscription.ack"
                elif case == "revoked":
                    access.allowed = False
            return [1]

    service = SocketService(hub, Mock(), Mock(wraps=Leases()), frozenset())
    task = asyncio.create_task(service._maintain(client, "c"))
    try:
        if case == "revoked":
            await asyncio.wait_for(task, 1)
        else:
            await asyncio.wait_for(renewed.wait(), 1)
    finally:
        if not task.done():
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
    if case == "lost":
        assert client.outgoing.get_nowait() == {"type": "resync_required", "reason": "gap"}
    elif case == "delayed":
        assert client.outgoing.get_nowait()["type"] == "inbox.changed"
    elif case == "revoked":
        assert client.close_code == 4403
    else:
        assert client.subscriptions["i"] is not sub
    assert client.outgoing.empty()


@pytest.mark.asyncio
@pytest.mark.case(id="RT-001")
async def test_bind_precedes_replay_and_ack_and_merges_live_event(setup):
    hub, broker, _, history, principal = setup
    investigation_id = uuid4()
    history.events = [{"type": "investigation.started", "sequence": 1, "event_id": str(uuid4())}]
    client = hub.add(principal)

    async def publish_during_bind():
        await hub.deliver(
            "incidents.live",
            f"project.{history.project_id}.investigation.{investigation_id}",
            {"type": "investigation.progress", "sequence": 2, "event_id": str(uuid4())},
        )

    broker.on_bind = publish_during_bind
    await hub.subscribe(client, InvestigationSubscription("x", investigation_id, 0))
    received = [client.outgoing.get_nowait() for _ in range(3)]
    assert [item["type"] for item in received] == [
        "investigation.started",
        "investigation.progress",
        "subscription.ack",
    ]
    assert received[-1]["last_sequence"] == 2
    assert broker.binds == [
        ("incidents.live", f"project.{history.project_id}.investigation.{investigation_id}")
    ]


@pytest.mark.asyncio
@pytest.mark.case(id="RT-018")
async def test_replay_delivers_history_larger_than_the_outgoing_queue(setup):
    hub, _, _, history, principal = setup
    client = hub.add(principal)
    history.events = [{"sequence": seq} for seq in range(1, 101)]

    async def receive():
        return [await client.outgoing.get() for _ in range(101)]

    async with asyncio.timeout(1):
        _, received = await asyncio.gather(
            hub.subscribe(client, InvestigationSubscription("history", uuid4(), 0)),
            receive(),
        )

    assert [event["sequence"] for event in received[:-1]] == list(range(1, 101))
    assert received[-1]["type"] == "subscription.ack"
    assert received[-1]["last_sequence"] == 100
    assert client.close_code is None


@pytest.mark.asyncio
@pytest.mark.case(id="RT-002")
async def test_one_binding_per_replica_and_revocation_stops_delivery(setup):
    hub, broker, access, history, principal = setup
    clients = [hub.add(principal), hub.add(principal)]
    for index, client in enumerate(clients):
        await hub.subscribe(client, ProjectSubscription(str(index), history.project_id))
        client.outgoing.get_nowait()
    assert len(broker.binds) == 4  # exact and descendants in both source exchanges
    await hub.deliver(
        "incidents.live",
        f"project.{history.project_id}",
        {"type": "incident.created", "project_id": str(history.project_id)},
    )
    assert all(client.outgoing.get_nowait()["type"] == "incident.created" for client in clients)
    access.allowed = False
    await hub.deliver(
        "incidents.live",
        f"project.{history.project_id}",
        {"type": "incident.updated", "project_id": str(history.project_id)},
    )
    assert all(client.close_code == 4403 for client in clients)


@pytest.mark.asyncio
@pytest.mark.case(id="RT-024")
async def test_ordered_fanout_isolates_full_queue_and_replaced_subscription(setup, monkeypatch):
    hub, _, access, history, principal = setup
    investigation = uuid4()
    key = f"project.{history.project_id}.investigation.{investigation}"
    command = InvestigationSubscription("i", investigation, 0)
    fast, slow, replaced = (hub.add(principal) for _ in range(3))
    for client in (fast, slow, replaced):
        await hub.subscribe(client, command)
        client.outgoing.get_nowait()
    while not slow.outgoing.full():
        slow.offer({"type": "heartbeat"})

    started, resume = asyncio.Event(), asyncio.Event()
    require = access.require

    async def blocked_check(*args):
        started.set()
        await resume.wait()
        return await require(*args)

    monkeypatch.setattr(access, "require", blocked_check)
    first = asyncio.create_task(hub.deliver("incidents.live", key, {"sequence": 1}))
    await asyncio.wait_for(started.wait(), 1)
    monkeypatch.setattr(access, "require", require)
    second = asyncio.create_task(hub.deliver("incidents.live", key, {"sequence": 2}))
    await asyncio.sleep(0)
    await hub.unsubscribe(replaced, "i")
    await hub.subscribe(replaced, InboxSubscription("i"))
    resume.set()
    await asyncio.wait_for(asyncio.gather(first, second), 1)
    assert fast.close_code is None
    assert [fast.outgoing.get_nowait()["sequence"] for _ in range(2)] == [1, 2]
    assert slow.close_code == 1012
    assert replaced.outgoing.get_nowait()["type"] == "subscription.ack"
    assert replaced.outgoing.empty() and replaced.close_code is None


@pytest.mark.asyncio
@pytest.mark.case(id="RT-027")
@pytest.mark.parametrize("replace", [False, True])
@pytest.mark.parametrize("case", ["gap", "delivery", "periodic", "inbox", "session"])
async def test_subscription_replacement_barrier(setup, monkeypatch, case, replace):
    hub, _, access, history, principal = setup
    client = hub.add(principal)
    investigation = uuid4()
    key = f"project.{history.project_id}.investigation.{investigation}"
    command = InvestigationSubscription("i", investigation, 0)
    await hub.subscribe(client, InboxSubscription("i") if case == "inbox" else command)
    client.outgoing.get_nowait()
    old = client.subscriptions["i"]
    old.revision = 1
    started, resume = asyncio.Event(), asyncio.Event()

    class Gate(asyncio.Lock):
        async def acquire(self):
            started.set()
            await resume.wait()
            return await super().acquire()

    async def deny(*args):
        started.set()
        await resume.wait()
        if case == "inbox":
            return False
        raise PermissionError

    gate = Gate()
    require = AsyncMock(wraps=access.require)
    if case == "gap":
        hub._deliveries["incidents.live", key] = gate
        monkeypatch.setattr(access, "require", require)
        operation = hub.deliver("incidents.live", key, {"sequence": 1}, revision=3)
    elif case == "inbox":
        operation = hub.deliver("notifications.live", old.route, {"type": "inbox.changed"})
    elif case == "periodic":
        operation = hub.check_permissions(client)
    else:
        operation = hub.deliver("incidents.live", key, {"sequence": 1})
    async with asyncio.timeout(3), asyncio.TaskGroup() as group:
        with monkeypatch.context() as patch:
            if case != "gap":
                patch.setattr(access, "live" if case == "inbox" else "require", deny)
            group.create_task(operation)
            await started.wait()
        if replace:
            await hub.unsubscribe(client, "i")
            await hub.subscribe(client, InboxSubscription("i"))
        if case == "session":
            access.allowed = False
        resume.set()
    if replace and case != "session":
        assert client.close_code is None
        assert old.revision == 1
        require.assert_not_awaited()
        assert client.outgoing.get_nowait()["type"] == "subscription.ack"
        assert client.outgoing.empty()
        current = client.subscriptions["i"]
        await hub.deliver("notifications.live", current.route, {"type": "inbox.changed"})
        assert client.outgoing.get_nowait()["type"] == "inbox.changed"
    elif case == "gap":
        assert client.close_code == 1012
        assert client.outgoing.get_nowait()["reason"] == "gap"
    else:
        assert client.close_code == 4403
    assert client.outgoing.empty()
    await hub.remove(client)
    assert not hub._routes and not hub._clients and not hub._bindings._bindings
    await hub._bindings.close()


@pytest.mark.asyncio
@pytest.mark.case(id="RT-003")
async def test_broker_loss_requests_resync(setup):
    hub, _, _, _, principal = setup
    client = hub.add(principal)
    await hub.broker_lost()
    assert client.outgoing.get_nowait() == {"type": "resync_required", "reason": "broker_lost"}


@pytest.mark.asyncio
@pytest.mark.case(id="RT-016")
async def test_project_permission_cannot_read_investigation_events(setup):
    hub, _, access, history, principal = setup
    access.report_allowed = False
    client = hub.add(principal)
    investigation_id = uuid4()
    with pytest.raises(PermissionError):
        await hub.subscribe(client, InvestigationSubscription("i", investigation_id, 0))
    await hub.subscribe(client, ProjectSubscription("p", history.project_id))
    assert client.outgoing.get_nowait()["type"] == "subscription.ack"
    await hub.deliver(
        "incidents.live",
        f"project.{history.project_id}.investigation.{investigation_id}",
        {"type": "investigation.started", "sequence": 1},
    )
    assert client.outgoing.empty()
    assert client.close_code is None


@pytest.mark.asyncio
@pytest.mark.case(id="RT-004")
async def test_periodic_check_closes_access_revoked_without_new_events(setup):
    hub, _, access, history, principal = setup
    client = hub.add(principal)
    await hub.subscribe(client, ProjectSubscription("p", history.project_id))
    access.allowed = False
    await hub.check_permissions(client)
    assert client.close_code == 4403


@pytest.mark.asyncio
@pytest.mark.case(id="RT-019")
@pytest.mark.parametrize("kind", ["review.created", "tool.completed", "hypothesis.created"])
@pytest.mark.parametrize("descendant", [False, True])
@pytest.mark.parametrize("report_allowed", [False, True])
async def test_project_subscription_filters_report_material_even_on_root_route(
    setup, kind, descendant, report_allowed
):
    hub, _, access, history, principal = setup
    access.report_allowed = report_allowed
    client = hub.add(principal)
    await hub.subscribe(client, ProjectSubscription("p", history.project_id))
    assert client.outgoing.get_nowait()["type"] == "subscription.ack"
    key = f"project.{history.project_id}"
    if descendant:
        key += f".investigation.{uuid4()}"
    event = {"type": kind, "description": "restricted Review/AI text"}
    await hub.deliver("incidents.live", key, event)
    if report_allowed:
        assert client.outgoing.get_nowait() == event
    else:
        assert client.outgoing.empty()
    access.report_allowed = False
    await hub.deliver("incidents.live", key, event)
    assert client.outgoing.empty()
    assert client.close_code is None
    await hub.deliver(
        "incidents.live", f"project.{history.project_id}", {"type": "incident.updated"}
    )
    assert client.outgoing.get_nowait()["type"] == "incident.updated"


@pytest.mark.asyncio
@pytest.mark.case(id="RT-020")
async def test_replay_rechecks_report_access_after_fetch(setup, monkeypatch):
    hub, broker, access, history, principal = setup
    client = hub.add(principal)

    async def revoked_page(investigation_id, after_sequence, token):
        access.report_allowed = False
        yield [{"sequence": 1, "type": "tool.completed", "text": "restricted AI text"}]

    monkeypatch.setattr(history, "pages_after", revoked_page)
    with pytest.raises(PermissionError):
        await hub.subscribe(client, InvestigationSubscription("replay", uuid4(), 0))
    assert client.outgoing.empty()
    assert not client.subscriptions
    assert broker.binds


@pytest.mark.asyncio
@pytest.mark.case(id="RT-005")
async def test_limits_and_subscription_ids(setup):
    hub, _, _, history, principal = setup
    client = hub.add(principal)
    await hub.subscribe(client, ProjectSubscription("0", history.project_id))
    client.outgoing.get_nowait()
    with pytest.raises(ValueError):
        await hub.subscribe(client, InboxSubscription("0"))
    for index in range(1, 10):
        await hub.subscribe(client, ProjectSubscription(str(index), history.project_id))
        client.outgoing.get_nowait()
    with pytest.raises(ValueError):
        await hub.subscribe(client, InboxSubscription("extra"))


@pytest.mark.asyncio
@pytest.mark.case(id="RT-013")
async def test_project_deletion_closes_every_member_but_removal_targets_one(setup):
    hub, _, _, history, principal = setup
    other = Principal(uuid4(), uuid4(), "other-token", 9999999999)
    clients = [hub.add(principal), hub.add(other)]
    for client in clients:
        await hub.subscribe(client, ProjectSubscription("p", history.project_id))
    await hub.deliver(
        "projects.live",
        "control.member.removed",
        {"project_id": str(history.project_id), "user_id": str(principal.user_id)},
    )
    assert [client.close_code for client in clients] == [4403, None]
    await hub.deliver(
        "projects.live",
        "control.project.deleting",
        {"project_id": str(history.project_id)},
    )
    assert clients[1].close_code == 4403


@pytest.mark.asyncio
@pytest.mark.case(id="RT-014")
async def test_replay_rechecks_access_before_sending_history(setup):
    hub, broker, access, history, principal = setup
    investigation_id = uuid4()
    history.events = [{"type": "investigation.started", "sequence": 1}]
    client = hub.add(principal)

    async def revoke_after_bind():
        access.allowed = False

    broker.on_bind = revoke_after_bind
    with pytest.raises(PermissionError):
        await hub.subscribe(client, InvestigationSubscription("x", investigation_id, 0))
    assert client.outgoing.empty()
    assert not client.subscriptions
