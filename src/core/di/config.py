from dishka import Provider, Scope, from_context
from opentelemetry.sdk.trace import TracerProvider

from src.core.config import Config


class ConfigProvider(Provider):
    scope = Scope.APP

    config = from_context(Config)
    tracer = from_context(TracerProvider)
