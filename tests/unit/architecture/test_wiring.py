import ast
from pathlib import Path

import httpx
import pytest
from dishka import AsyncContainer, Scope
from redis.asyncio import Redis

from src.api.events.services.socket_service import SocketService
from src.api.events.services.subscription_service import SubscriptionService
from src.core.rabbitmq.bindings import BindingService
from src.core.rabbitmq.client import LiveBroker
from src.main import app


@pytest.mark.case(id="RT-021")
async def test_websockets_share_replica_resources():
    container: AsyncContainer = app.state.dishka_container
    try:
        async with (
            container(scope=Scope.SESSION) as first,
            container(scope=Scope.SESSION) as second,
        ):
            for dependency in (
                SocketService,
                SubscriptionService,
                BindingService,
                LiveBroker,
                Redis,
                httpx.AsyncClient,
            ):
                instance = await container.get(dependency)
                assert await first.get(dependency) is instance
                assert await second.get(dependency) is instance
    finally:
        await container.close()


@pytest.mark.case(id="RT-022")
def test_core_does_not_import_api_outside_di():
    core = Path(__file__).resolve().parents[3] / "src" / "core"
    for path in core.rglob("*.py"):
        if path.is_relative_to(core / "di"):
            continue
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Import):
                modules = [name.name for name in node.names]
            elif isinstance(node, ast.ImportFrom):
                modules = [
                    f"{node.module}.{name.name}" if node.module else name.name
                    for name in node.names
                ]
            else:
                continue
            assert all(name != "src.api" and not name.startswith("src.api.") for name in modules), (
                f"{path}:{node.lineno} imports API"
            )
