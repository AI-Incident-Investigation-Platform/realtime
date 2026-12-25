import gc
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager

import uvicorn
from dishka import AsyncContainer, make_async_container
from dishka.integrations.fastapi import setup_dishka
from fastapi import FastAPI
from opentelemetry.sdk.trace import TracerProvider

from src.api.events.router import router as events_router
from src.api.events.services.subscription_service import SubscriptionService
from src.api.health.router import router as health_router
from src.core.config import Config, cfg
from src.core.di import providers
from src.core.observability import setup_http_observability, setup_logging, setup_tracing
from src.core.rabbitmq.bindings import BindingService
from src.core.rabbitmq.client import LiveBroker


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    container: AsyncContainer = app.state.dishka_container
    async with AsyncExitStack() as cleanup:
        tracer = await container.get(TracerProvider)
        cleanup.callback(tracer.shutdown)
        cleanup.push_async_callback(container.close)
        settings = await container.get(Config)
        settings.check_required()
        setup_logging()

        broker = await container.get(LiveBroker)
        bindings = await container.get(BindingService)
        subscriptions = await container.get(SubscriptionService)
        cleanup.callback(subscriptions.disconnect_clients)
        await broker.start(subscriptions.deliver, subscriptions.broker_lost, bindings.restore)
        gc.collect()
        gc.freeze()
        yield


app = FastAPI(title="AIIP realtime", version=cfg.service.version, lifespan=lifespan)
setup_http_observability(app)
tracer = setup_tracing(app, cfg.service.otlp_endpoint)
container = make_async_container(*providers, context={Config: cfg, TracerProvider: tracer})
setup_dishka(container, app)
app.include_router(health_router)
app.include_router(events_router)


def main() -> None:
    uvicorn.run(
        "src.main:app",
        host=cfg.service.host,
        port=cfg.service.port,
        lifespan="on",
        loop="auto",
        http="httptools",
        proxy_headers=True,
    )


if __name__ == "__main__":
    main()
