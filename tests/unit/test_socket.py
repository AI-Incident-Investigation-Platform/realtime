import json
from typing import Any
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest

from src.hub import Client, Principal
from src.socket import parse_command, serve_socket


@pytest.mark.case(id="RT-010")
def test_frame_limit_and_exact_command_shape():
    project_id = str(uuid4())
    command = {
        "action": "subscribe",
        "topic": "project",
        "subscription_id": "p",
        "project_id": project_id,
    }
    assert parse_command(json.dumps(command).encode()) == command
    with pytest.raises(ValueError):
        parse_command(b"{" + b" " * 4096 + b"}")
    with pytest.raises(ValueError):
        parse_command(json.dumps({**command, "routing_key": "project.#"}).encode())
    with pytest.raises(ValueError):
        parse_command(json.dumps({**command, "project_id": "*"}).encode())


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
    await serve_socket(ws, hub, auth, leases, {"https://app.test"})
    ws.send_json.assert_not_awaited()
    ws.close.assert_awaited_once_with(code=4403)
