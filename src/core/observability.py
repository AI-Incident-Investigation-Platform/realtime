import asyncio
import json
import logging
import sys
import time
from datetime import UTC, datetime
from uuid import uuid4

from fastapi import FastAPI, Response
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.sdk.resources import SERVICE_NAME, SERVICE_VERSION, Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from prometheus_client import (
    CONTENT_TYPE_LATEST,
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
)
from starlette.datastructures import MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from src.core.config import cfg

log = logging.getLogger(__name__)
UNOBSERVED = {"/health", "/ready", "/health/live", "/health/ready", "/metrics"}


def trace_id() -> str | None:
    context = trace.get_current_span().get_span_context()
    return f"{context.trace_id:032x}" if context.is_valid else None


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        return json.dumps(
            {
                "timestamp": datetime.fromtimestamp(record.created, UTC).isoformat(),
                "service_name": "realtime",
                "level": record.levelname,
                "service_version": cfg.service.version,
                "trace_id": getattr(record, "trace_id", None) or trace_id(),
                "message": record.getMessage(),
            },
            ensure_ascii=False,
        )


def setup_logging() -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    logging.basicConfig(level=logging.INFO, handlers=[handler], force=True)
    logging.getLogger("uvicorn.access").setLevel(logging.WARNING)
    logging.getLogger("httpx").setLevel(logging.WARNING)


def setup_http_observability(app: FastAPI) -> None:
    registry = CollectorRegistry()
    requests = Counter(
        "http_requests_total",
        "Завершённые HTTP-запросы",
        ["method", "path", "status"],
        registry=registry,
    )
    duration = Histogram(
        "http_request_duration_seconds",
        "Длительность HTTP-запроса",
        ["method", "path"],
        registry=registry,
    )
    active = Gauge(
        "http_requests_active",
        "HTTP-запросы в обработке",
        ["method"],
        registry=registry,
    )

    def observe(inner: ASGIApp) -> ASGIApp:
        async def dispatch(scope: Scope, receive: Receive, send: Send) -> None:
            if scope["type"] != "http" or scope["path"] in UNOBSERVED:
                await inner(scope, receive, send)
                return
            request_id = trace_id() or uuid4().hex
            scope.setdefault("state", {})["request_id"] = request_id
            status: int | None = None
            interruption = ""

            async def send_response(message: Message) -> None:
                nonlocal status
                if message["type"] == "http.response.start":
                    message.setdefault("headers", [])
                    MutableHeaders(scope=message)["X-Request-ID"] = request_id
                    await send(message)
                    status = message["status"]
                else:
                    await send(message)

            started = time.monotonic()
            method = scope["method"]
            active.labels(method).inc()
            try:
                await inner(scope, receive, send_response)
            except asyncio.CancelledError:
                interruption = "cancelled"
                raise
            except Exception as exc:
                interruption = f"interrupted {type(exc).__name__}"
                raise
            finally:
                active.labels(method).dec()
                path = getattr(scope.get("route"), "path", "unmatched")
                elapsed = time.monotonic() - started
                label = str(status) if status is not None else "500"
                if interruption == "cancelled" and status is None:
                    label = "cancelled"
                requests.labels(method, path, label).inc()
                duration.labels(method, path).observe(elapsed)
                log.info(
                    "%s %s %s %.3fs%s",
                    method,
                    path,
                    label,
                    elapsed,
                    f" {interruption}" if interruption and label != "cancelled" else "",
                    extra={"trace_id": request_id},
                )

        return dispatch

    app.add_middleware(observe)

    @app.get("/metrics", include_in_schema=False)
    async def metrics() -> Response:
        return Response(generate_latest(registry), media_type=CONTENT_TYPE_LATEST)


def setup_tracing(app: FastAPI, endpoint: str | None) -> TracerProvider:
    provider = TracerProvider(
        resource=Resource.create({SERVICE_NAME: "realtime", SERVICE_VERSION: cfg.service.version})
    )
    if endpoint:
        provider.add_span_processor(
            BatchSpanProcessor(OTLPSpanExporter(endpoint=f"{endpoint.rstrip('/')}/v1/traces"))
        )
    FastAPIInstrumentor.instrument_app(
        app,
        tracer_provider=provider,
        excluded_urls="/health,/ready,/metrics",
        exclude_spans=["receive", "send"],
    )
    return provider
