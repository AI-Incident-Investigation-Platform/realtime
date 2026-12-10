import json
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest

from src.core.rabbitmq.client import LiveBroker


class Exchange:
    def __init__(self, name):
        self.name = name


class Queue:
    def __init__(self):
        self.bindings = []
        self.unbindings = []
        self.consume = AsyncMock()

    async def bind(self, exchange, routing_key):
        self.bindings.append((exchange.name, routing_key))

    async def unbind(self, exchange, routing_key):
        self.unbindings.append((exchange.name, routing_key))


@pytest.mark.asyncio
@pytest.mark.case(id="RT-008")
async def test_replica_queue_is_exclusive_bounded_and_control_bound():
    queue = Queue()
    channel = Mock(
        set_qos=AsyncMock(),
        declare_exchange=AsyncMock(side_effect=lambda name, *_args, **_kwargs: Exchange(name)),
        declare_queue=AsyncMock(return_value=queue),
    )
    connection = Mock(channel=AsyncMock(return_value=channel), close=AsyncMock())
    broker = LiveBroker("amqp://guest:guest@localhost/")
    with pytest.MonkeyPatch.context() as monkeypatch:
        monkeypatch.setattr("aio_pika.connect", AsyncMock(return_value=connection))
        await broker._connect()
    assert ("auth.live", "control.#") in queue.bindings
    assert ("projects.live", "control.#") in queue.bindings
    await broker.bind("incidents.live", f"project.{uuid4()}")
    assert queue.bindings[-1][0] == "incidents.live"
    channel.declare_queue.assert_awaited_once_with(
        "",
        durable=False,
        exclusive=True,
        auto_delete=True,
        arguments={
            "x-max-length": 1000,
            "x-max-length-bytes": 4194304,
            "x-message-ttl": 30000,
            "x-overflow": "drop-head",
        },
    )


@pytest.mark.case(id="RT-009")
def test_broker_unwraps_live_envelope():
    project = str(uuid4())
    incident = {"id": str(uuid4())}
    event_id = str(uuid4())
    occurred_at = "2026-11-26T15:00:00Z"
    payload = {
        "type": "incident.created",
        "message_id": event_id,
        "occurred_at": occurred_at,
        "project_id": project,
        "data": {"incident": {**incident, "version": 1, "description": None}, "changed": []},
    }
    assert LiveBroker.payload(json.dumps(payload).encode()) == {
        "type": "incident.created",
        "event_id": event_id,
        "occurred_at": occurred_at,
        "project_id": project,
        "incident": incident,
    }
    event = {"type": "investigation.started", "sequence": 1}
    wrapper = {"type": "investigation.event", "project_id": project, "data": event}
    assert LiveBroker.payload(json.dumps(wrapper).encode()) == event
