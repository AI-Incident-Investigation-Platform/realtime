"""Проверка access JWT по JWKS и проверка живой сессии."""

import asyncio
from typing import cast
from uuid import UUID

import httpx
import jwt
from aiip_kit.rate_limit import Budget, spend
from cryptography.hazmat.primitives.asymmetric.rsa import RSAPublicKey
from redis.asyncio import Redis

from src.core.security.dto import Principal


class JwksUnavailableError(Exception):
    """Не удалось загрузить ключи подписи из-за временного сбоя."""


class JwtAuthenticator:
    def __init__(
        self,
        http: httpx.AsyncClient,
        redis: Redis,
        jwks_url: str,
        issuer: str,
        audience: str,
        *,
        timeout: float = 2.0,
    ) -> None:
        self._http = http
        self._redis = redis
        self._jwks_url = jwks_url
        self._issuer = issuer
        self._audience = audience
        self._timeout = timeout
        self._keys: dict[str, RSAPublicKey] = {}
        self._lock = asyncio.Lock()

    async def authenticate(self, token: str | None) -> Principal:
        if not token:
            raise PermissionError("missing access token")
        try:
            kid = jwt.get_unverified_header(token)["kid"]
            key = self._keys.get(kid)
            if key is None:
                async with self._lock:
                    if kid not in self._keys:
                        self._keys = await self._load_keys()
                    key = self._keys.get(kid)
            if key is None:
                raise PermissionError("unknown signing key")
            payload = jwt.decode(
                token,
                key,
                algorithms=["RS256"],
                issuer=self._issuer,
                audience=self._audience,
                options={"require": ["iss", "aud", "sub", "sid", "iat", "exp"]},
            )
            principal = Principal(
                UUID(payload["sub"]), UUID(payload["sid"]), token, int(payload["exp"])
            )
            if not await self._redis.exists(f"auth:session:{principal.session_id}"):
                raise PermissionError("session revoked")
            await spend(self._redis, f"user:{principal.user_id}", Budget.SOCKET)
            return principal
        except (jwt.PyJWTError, KeyError, TypeError, ValueError, httpx.HTTPError) as exc:
            raise PermissionError("invalid access token") from exc

    async def _load_keys(self) -> dict[str, RSAPublicKey]:
        try:
            response = await self._http.get(self._jwks_url, timeout=self._timeout)
        except (httpx.TimeoutException, httpx.NetworkError, httpx.RemoteProtocolError) as exc:
            raise JwksUnavailableError from exc
        if response.is_server_error:
            raise JwksUnavailableError
        response.raise_for_status()
        return {
            item["kid"]: cast(RSAPublicKey, jwt.algorithms.RSAAlgorithm.from_jwk(item))
            for item in response.json()["keys"]
            if item.get("kty") == "RSA"
        }
