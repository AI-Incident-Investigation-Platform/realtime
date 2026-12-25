import time
from uuid import UUID, uuid4

from aiip_kit.messaging.publisher import revision_key
from redis.asyncio import Redis

from src.core.dragonfly.lease_scripts import ACQUIRE, RENEW


class ConnectionLeases:
    def __init__(self, redis: Redis, ttl_seconds: int = 45, limit: int = 2) -> None:
        self._redis = redis
        self._ttl_seconds = ttl_seconds
        self._limit = limit

    async def acquire(self, session_id: UUID) -> str | None:
        connection_id = str(uuid4())
        now = int(time.time())
        acquired = await self._redis.eval(
            ACQUIRE,
            1,
            f"realtime:session:{session_id}",
            now,
            now + self._ttl_seconds,
            self._limit,
            connection_id,
            self._ttl_seconds * 2,
        )
        return connection_id if acquired == 1 else None

    async def renew(self, session_id: UUID, connection_id: str) -> bool:
        return await self.renew_and_read(session_id, connection_id, []) is not None

    async def revision(self, route: str) -> int:
        return int(await self._redis.get(revision_key(route)) or 0)

    async def renew_and_read(
        self, session_id: UUID, connection_id: str, routes: list[str]
    ) -> list[int] | None:
        now = int(time.time())
        renewed = await self._redis.eval(
            RENEW,
            1 + len(routes),
            f"realtime:session:{session_id}",
            *(revision_key(route) for route in routes),
            connection_id,
            now,
            now + self._ttl_seconds,
            self._ttl_seconds * 2,
        )
        return list(renewed) if isinstance(renewed, list) else None

    async def release(self, session_id: UUID, connection_id: str) -> None:
        await self._redis.zrem(f"realtime:session:{session_id}", connection_id)
