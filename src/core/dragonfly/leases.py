import time
from uuid import UUID, uuid4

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
        now = int(time.time())
        renewed = await self._redis.eval(
            RENEW,
            1,
            f"realtime:session:{session_id}",
            connection_id,
            now,
            now + self._ttl_seconds,
            self._ttl_seconds * 2,
        )
        return renewed == 1

    async def release(self, session_id: UUID, connection_id: str) -> None:
        await self._redis.zrem(f"realtime:session:{session_id}", connection_id)
