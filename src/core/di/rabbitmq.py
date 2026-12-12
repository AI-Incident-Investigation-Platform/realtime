from collections.abc import AsyncIterator

from dishka import Provider, Scope, provide

from src.core.config import Config
from src.core.rabbitmq.bindings import BindingService
from src.core.rabbitmq.client import LiveBroker


class RabbitMQProvider(Provider):
    scope = Scope.APP

    @provide
    async def broker(self, config: Config) -> AsyncIterator[LiveBroker]:
        settings = config.rabbitmq
        broker = LiveBroker(
            settings.rabbitmq_url,
            timeout=settings.timeout,
            retry_delay=settings.retry_delay,
            settings=settings,
        )
        try:
            yield broker
        finally:
            await broker.close()

    @provide
    async def bindings(self, config: Config, broker: LiveBroker) -> AsyncIterator[BindingService]:
        service = BindingService(broker, unbind_delay=config.rabbitmq.unbind_delay)
        try:
            yield service
        finally:
            await service.close()
