import json
from typing import Any
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest

from src.api.events.connection import Client
from src.api.events.dto import ProjectSubscription
from src.api.events.parser import WebSocketCommandParser
from src.api.events.services.socket_service import SocketService
from src.core.security.dto import Principal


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
