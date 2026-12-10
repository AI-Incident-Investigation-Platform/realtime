from src.core.di.api import ApiProvider
from src.core.di.clients import ClientsProvider
from src.core.di.config import ConfigProvider
from src.core.di.rabbitmq import RabbitMQProvider
from src.core.di.security import SecurityProvider

providers = (
    ConfigProvider(),
    ClientsProvider(),
    RabbitMQProvider(),
    SecurityProvider(),
    ApiProvider(),
)
