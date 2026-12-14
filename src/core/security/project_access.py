from uuid import UUID

from aiip_kit.access.checker import AccessChecker
from aiip_kit.access.model import Principal as AclPrincipal
from aiip_kit.errors import NotAuthenticatedError, PermissionDeniedError, ProjectNotFoundError
from redis.asyncio import Redis

from src.core.security.dto import Principal


class ProjectAccess:
    def __init__(self, checker: AccessChecker, redis: Redis) -> None:
        self._checker = checker
        self._redis = redis

    async def require(
        self, principal: Principal, project_id: UUID, permission: str
    ) -> frozenset[str]:
        try:
            grant = await self._checker.require(
                AclPrincipal(principal.user_id, principal.session_id), project_id, permission
            )
            return grant.permissions
        except (NotAuthenticatedError, PermissionDeniedError, ProjectNotFoundError) as exc:
            raise PermissionError("access revoked") from exc

    async def live(self, principal: Principal) -> bool:
        return bool(await self._redis.exists(f"auth:session:{principal.session_id}"))
