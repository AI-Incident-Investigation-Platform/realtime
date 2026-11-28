"""FastAPI entrypoint for the realtime replica."""

from contextlib import asynccontextmanager

import httpx
from aiip_kit.access.checker import DragonflyAccessChecker
from aiip_kit.access.source import HttpAclSource
from aiip_kit.service_auth.provider import AuthServiceTokenProvider
from fastapi import FastAPI, WebSocket
from fastapi.responses import JSONResponse, Response
from redis.asyncio import Redis
from redis.exceptions import RedisError

from src.broker import LiveBroker
from src.config import Settings
from src.history import HttpHistory
from src.hub import Hub
from src.observability import setup_http_observability, setup_logging, setup_tracing
from src.security import ConnectionLeases, JwtAuthenticator, ProjectAccess
from src.socket import serve_socket


def create_app(config: Settings | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        setup_logging()
        settings = config or Settings.load()
        redis = Redis.from_url(settings.redis_url, decode_responses=True, socket_timeout=2)
        http = httpx.AsyncClient(timeout=3)
        broker = LiveBroker(settings.rabbitmq_url)
        token_provider = AuthServiceTokenProvider(
            http, settings.auth_url, settings.client_id, settings.client_secret
        )
        acl_source = HttpAclSource(
            http,
            settings.projects_url,
            lambda: token_provider.token("projects", ["projects.acl.read"]),
        )
        checker = DragonflyAccessChecker(redis, acl_source)
        access = ProjectAccess(checker, redis)
        hub = Hub(broker, access, HttpHistory(http, settings.incidents_url))
        auth = JwtAuthenticator(http, redis, settings.jwks_url, settings.issuer, settings.audience)
        leases = ConnectionLeases(redis)
        app.state.runtime = (settings, redis, http, broker, hub, auth, leases)
        try:
            await broker.start(hub.deliver, hub.broker_lost, hub.rebind)
            yield
        finally:
            for client in tuple(hub.clients):
                client.close_code = 1012
            await broker.close()
            await http.aclose()
            await redis.aclose()
            if tracer is not None:
                tracer.shutdown()

    app = FastAPI(title="AIIP realtime", lifespan=lifespan)
    setup_http_observability(app)

    @app.get("/health/live", include_in_schema=False)
    @app.get("/health")
    async def live() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/health/ready", include_in_schema=False)
    @app.get("/ready")
    async def ready() -> Response:
        runtime = getattr(app.state, "runtime", None)
        if runtime is None:
            return JSONResponse({"status": "unavailable"}, status_code=503)
        _, redis, _, broker, _, _, _ = runtime
        try:
            if broker.ready and await redis.ping():
                return JSONResponse({"status": "ok"})
        except RedisError:
            pass
        return JSONResponse({"status": "unavailable"}, status_code=503)

    @app.websocket("/ws/v1/events")
    async def events(websocket: WebSocket) -> None:
        settings, _, _, _, hub, auth, leases = app.state.runtime
        await serve_socket(websocket, hub, auth, leases, set(settings.allowed_origins))

    tracer = setup_tracing(app, config.otlp_endpoint) if config is not None else None
    return app


app = create_app()
