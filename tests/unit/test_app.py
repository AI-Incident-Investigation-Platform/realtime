import httpx
import pytest
from dishka import AsyncContainer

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
