import asyncio

import httpx
import pytest
from dishka import AsyncContainer
from fastapi import FastAPI
from starlette.types import Message, Receive, Scope, Send

from src.core.observability import JsonFormatter, setup_http_observability
from src.main import app


@pytest.mark.asyncio
@pytest.mark.case(id="RT-012")
async def test_liveness_endpoint_needs_no_external_services():
    container: AsyncContainer = app.state.dishka_container
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as http:
            response = await http.get("/health")
            assert (await http.get("/health/live")).json() == response.json()
            assert (await http.get("/ready")).status_code == 503
            assert (await http.get("/health/ready")).json() == {"status": "unavailable"}
            metrics = await http.get("/metrics")
            assert 'http_requests_total{method="GET",path="/health"' not in metrics.text
    finally:
        await container.close()
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


@pytest.mark.case(id="RT-028")
@pytest.mark.parametrize("stage", ["before", "start", "body"])
@pytest.mark.parametrize("cancel", [True, False])
async def test_interrupted_response(
    stage: str, cancel: bool, caplog: pytest.LogCaptureFixture
) -> None:
    api = FastAPI()
    setup_http_observability(api)
    failure = asyncio.CancelledError() if cancel else RuntimeError("sensitive")

    @api.post("/cut/{item}", status_code=202)
    async def operation() -> None:
        if stage == "before":
            raise failure

    async def interrupt(scope: Scope, receive: Receive, send: Send) -> None:
        async def cut(message: Message) -> None:
            if scope["method"] == "POST" and message["type"] == f"http.response.{stage}":
                raise failure
            await send(message)

        await api(scope, receive, cut)

    caplog.set_level("INFO", logger="src.core.observability")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=interrupt), base_url="http://test"
    ) as client:
        before = (await client.get("/metrics")).text
        with pytest.raises(type(failure)) as caught:
            await client.post("/cut/sensitive")
        assert caught.value is failure
        after = (await client.get("/metrics")).text
    status = "202" if stage == "body" else "cancelled" if cancel else "500"
    labels = 'method="POST",path="/cut/{item}"'
    key = f'http_requests_total{{{labels},status="{status}"}} '

    def count(data: str) -> float:
        return next((float(row[len(key) :]) for row in data.splitlines() if row.startswith(key)), 0)

    assert count(after) == count(before) + 1
    assert 'http_requests_active{method="POST"} 0.0' in after
    (record,) = [r for r in caplog.records if r.name == "src.core.observability"]
    rendered = JsonFormatter().format(record)
    assert "sensitive" not in rendered
    assert ("cancelled" if cancel else "RuntimeError") in rendered
