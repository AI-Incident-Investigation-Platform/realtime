from redis.asyncio import Redis
from redis.exceptions import RedisError

from src.core.rabbitmq.client import LiveBroker


class HealthService:
    def __init__(self, broker: LiveBroker, redis: Redis) -> None:
        self._broker = broker
        self._redis = redis

    async def ready(self) -> bool:
        if not self._broker.ready:
            return False
        try:
            return bool(await self._redis.ping())
        except RedisError:
            return False
