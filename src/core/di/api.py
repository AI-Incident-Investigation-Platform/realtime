from dishka import Provider, Scope, alias, provide

from src.api.events.services.socket_service import SocketService
from src.api.events.services.subscription_service import Access, History, SubscriptionService
from src.api.health.service import HealthService
from src.core.config import Config
from src.core.dragonfly.leases import ConnectionLeases
from src.core.incidents.client import IncidentsClient
from src.core.rabbitmq.bindings import BindingService
from src.core.security.project_access import ProjectAccess


class ApiProvider(Provider):
    scope = Scope.APP

    access = alias(ProjectAccess, provides=Access)
    history = alias(IncidentsClient, provides=History)

    @provide
    def subscriptions(
        self, bindings: BindingService, access: Access, history: History, leases: ConnectionLeases
    ) -> SubscriptionService:
        return SubscriptionService(bindings, access, history, leases)

    sockets = provide(SocketService)
    health = provide(HealthService)

    @provide
    def allowed_origins(self, config: Config) -> frozenset[str]:
        return frozenset(config.service.allowed_origins)
