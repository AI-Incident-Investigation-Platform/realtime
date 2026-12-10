from unittest.mock import AsyncMock, Mock, call

import pytest

from src.core.rabbitmq.bindings import BindingService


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
