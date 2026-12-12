from collections.abc import AsyncIterator

import httpx
from dishka import Provider, Scope, provide
from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
from opentelemetry.instrumentation.redis import RedisInstrumentor
from opentelemetry.sdk.trace import TracerProvider
from redis.asyncio import Redis

from src.core.config import Config
from src.core.incidents.client import IncidentsClient


class ClientsProvider(Provider):
    scope = Scope.APP

    @provide
    async def http(
        self, config: Config, tracer: TracerProvider
    ) -> AsyncIterator[httpx.AsyncClient]:
        async with httpx.AsyncClient(timeout=config.service.http_timeout) as client:
            HTTPXClientInstrumentor.instrument_client(client, tracer_provider=tracer)
            yield client

    @provide
    async def redis(self, config: Config, tracer: TracerProvider) -> AsyncIterator[Redis]:
        async with Redis.from_url(
            # Без lifespan readiness остаётся закрытой и не делает ping.
            config.dragonfly.redis_url or "redis://",
            decode_responses=True,
            socket_timeout=config.dragonfly.timeout,
        ) as client:
            RedisInstrumentor.instrument_client(client, tracer_provider=tracer)
            yield client

    @provide
    def incidents(self, config: Config, client: httpx.AsyncClient) -> IncidentsClient:
        return IncidentsClient(client, config.incidents.incidents_url, config.incidents.timeout)
