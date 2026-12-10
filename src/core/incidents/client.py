"""Read-only catch-up from the incidents owner using the user's access token."""

from collections.abc import AsyncIterator
from typing import Any
from uuid import UUID

import httpx

from src.core.incidents.exc import HistoryNotFoundError, HistoryUnavailableError


class IncidentsClient:
    def __init__(self, http: httpx.AsyncClient, base_url: str, timeout: float = 3.0) -> None:
        self._http = http
        self._base_url = base_url.rstrip("/")
        self._timeout = timeout

    async def project(self, investigation_id: UUID, token: str) -> UUID:
        body = await self._get(f"/api/v1/investigations/{investigation_id}", token)
        return UUID(body["project_id"])

    async def pages_after(
        self, investigation_id: UUID, after_sequence: int, token: str
    ) -> AsyncIterator[list[dict[str, Any]]]:
        sequence = after_sequence
        while True:
            body = await self._get(
                f"/api/v1/investigations/{investigation_id}/events",
                token,
                params={"after_sequence": sequence, "limit": 100},
            )
            page = body["items"]
            yield page
            if not body.get("next_cursor"):
                return
            next_sequence = max((int(item["sequence"]) for item in page), default=sequence)
            if next_sequence <= sequence:
                raise ValueError("history page made no progress")
            sequence = next_sequence

    async def _get(
        self, path: str, token: str, *, params: dict[str, int] | None = None
    ) -> dict[str, Any]:
        try:
            response = await self._http.get(
                f"{self._base_url}{path}",
                params=params,
                headers={"Cookie": f"access_token={token}"},
                timeout=self._timeout,
            )
            response.raise_for_status()
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code == 404:
                raise HistoryNotFoundError from exc
            raise HistoryUnavailableError from exc
        except httpx.RequestError as exc:
            raise HistoryUnavailableError from exc
        body = response.json()
        if not isinstance(body, dict):
            raise ValueError("history response must be an object")
        return body
