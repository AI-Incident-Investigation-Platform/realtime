import time
from typing import Any, cast
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import httpx
import jwt
import pytest
from aiip_kit.rate_limit import BudgetError
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi import WebSocket

from src.api.events.services.socket_service import SocketService
from src.api.events.transport import WebSocketTransport
from src.core.security.authenticator import JwtAuthenticator


@pytest.mark.asyncio
@pytest.mark.case(id="RT-036")
async def test_exhausted_budget_denies_handshake_before_lease() -> None:
    send = AsyncMock()
    ws = WebSocket(
        {"type": "websocket", "extensions": {"websocket.http.response": {}}}, AsyncMock(), send
    )
    leases = AsyncMock()
    auth = AsyncMock()
    auth.authenticate.side_effect = BudgetError(1)
    service = SocketService(Mock(), auth, leases, frozenset({"test"}))
    await service.serve(WebSocketTransport(ws), "test", "token")
    leases.acquire.assert_not_awaited()
    start = send.await_args_list[0].args[0]
    assert start["status"] == 429
    assert dict(start["headers"])[b"retry-after"] == b"1"


@pytest.mark.asyncio
@pytest.mark.case(id="RT-007")
async def test_jwt_validates_signature_claims_and_live_session():
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    jwk = jwt.algorithms.RSAAlgorithm.to_jwk(key.public_key(), as_dict=True)
    jwk["kid"] = "test"
    user_id, session_id = uuid4(), uuid4()

    def handler(request):
        return httpx.Response(200, json={"keys": [jwk]})

    class Sessions:
        alive = True
        eval = AsyncMock(return_value=0)

        async def exists(self, key):
            assert key == f"auth:session:{session_id}"
            return self.alive

    sessions = Sessions()
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        auth = JwtAuthenticator(http, cast(Any, sessions), "http://auth/jwks", "auth", "aiip")
        token = jwt.encode(
            {
                "iss": "auth",
                "aud": "aiip",
                "sub": str(user_id),
                "sid": str(session_id),
                "iat": int(time.time()),
                "exp": int(time.time()) + 60,
            },
            key,
            algorithm="RS256",
            headers={"kid": "test"},
        )
        assert (await auth.authenticate(token)).user_id == user_id
        sessions.alive = False
        with pytest.raises(PermissionError):
            await auth.authenticate(token)
        sessions.eval.assert_awaited_once()


@pytest.fixture(scope="module")
def handshake_token() -> str:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    return jwt.encode({}, key, algorithm="RS256", headers={"kid": "test"})


@pytest.mark.case(id="RT-033")
@pytest.mark.parametrize(
    ("failure", "expected"),
    [
        ("timeout", 503),
        ("connect", 503),
        ("503", 503),
        ("502", 503),
        ("404", 4401),
        ("malformed", 4401),
        ("unknown", 4401),
        ("invalid", 4401),
        ("origin", 4403),
        ("no_extension", 1012),
    ],
)
async def test_jwks_handshake_denial(failure: str, expected: int, handshake_token: str) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if failure == "timeout":
            raise httpx.ReadTimeout("sensitive")
        if failure == "connect":
            raise httpx.ConnectError("sensitive")
        if failure == "unknown":
            return httpx.Response(200, json={"keys": []})
        if failure == "malformed":
            return httpx.Response(200, text="sensitive")
        if failure == "no_extension":
            return httpx.Response(503)
        return httpx.Response(int(failure), text="sensitive")

    send = AsyncMock()
    extensions: dict[str, dict[str, object]] = (
        {} if failure == "no_extension" else {"websocket.http.response": {}}
    )
    ws = WebSocket({"type": "websocket", "extensions": extensions}, AsyncMock(), send)
    leases = AsyncMock()
    sessions = AsyncMock()
    token = "invalid" if failure == "invalid" else handshake_token
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        auth = JwtAuthenticator(http, sessions, "http://auth/jwks", "auth", "aiip")
        service = SocketService(Mock(), auth, leases, frozenset({"test"}))
        origin = "other" if failure == "origin" else "test"
        await service.serve(WebSocketTransport(ws), origin, token)
    sessions.exists.assert_not_awaited()
    leases.acquire.assert_not_awaited()
    messages = [call.args[0] for call in send.await_args_list]
    if expected == 503:
        start, body = messages
        assert start["type"] == "websocket.http.response.start"
        assert start["status"] == 503
        assert body["type"] == "websocket.http.response.body"
        assert body["body"] == b""
        assert "sensitive" not in repr(messages)
    else:
        (close,) = messages
        assert close["type"] == "websocket.close"
        assert close["code"] == expected
