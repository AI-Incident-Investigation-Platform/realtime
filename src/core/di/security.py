import httpx
from aiip_kit.access.checker import AccessChecker, DragonflyAccessChecker
from aiip_kit.access.source import HttpAclSource
from aiip_kit.service_auth.provider import AuthServiceTokenProvider
from dishka import Provider, Scope, provide
from redis.asyncio import Redis

from src.core.config import Config
from src.core.dragonfly.leases import ConnectionLeases
from src.core.security.authenticator import JwtAuthenticator
from src.core.security.project_access import ProjectAccess


class SecurityProvider(Provider):
    scope = Scope.APP

    access = provide(ProjectAccess)

    @provide
    def leases(self, redis: Redis) -> ConnectionLeases:
        return ConnectionLeases(redis)

    @provide
    def service_tokens(self, config: Config, http: httpx.AsyncClient) -> AuthServiceTokenProvider:
        auth = config.auth
        return AuthServiceTokenProvider(http, auth.auth_url, auth.client_id, auth.client_secret)

    @provide
    def checker(
        self,
        config: Config,
        redis: Redis,
        http: httpx.AsyncClient,
        tokens: AuthServiceTokenProvider,
    ) -> AccessChecker:
        source = HttpAclSource(
            http,
            config.projects.projects_url,
            lambda: tokens.token("projects", ["projects.acl.read"]),
        )
        return DragonflyAccessChecker(redis, source)

    @provide
    def authenticator(
        self, config: Config, http: httpx.AsyncClient, redis: Redis
    ) -> JwtAuthenticator:
        auth = config.auth
        return JwtAuthenticator(
            http, redis, auth.jwks_url, auth.issuer, auth.audience, timeout=auth.jwks_timeout
        )
