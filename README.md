# AIIP realtime

WebSocket gateway for live investigation events, project changes, and a user's inbox. Each replica owns an exclusive RabbitMQ queue and only binds routing keys needed by its local sockets. No event history or database is stored here; investigation catch-up reads `incidents` with the user's access token.

## Local development

Requires Python 3.14, `uv` and the adjacent `../aiip-kit` checkout.
Run `make config`, then use the credentials issued by
`make -C ../infra service name=realtime` and the auth service client secret.
The config file is ignored by git. Start infrastructure forwarding and use
`make run`.

The example uses TOML sections. Existing flat TOML and `REALTIME_<FIELD>`
environment variables still work; nested environment variables such as
`REALTIME_SERVICE__PORT` take precedence over their flat equivalents.

`make check` runs format, lint, and mypy. `make test` runs network-free unit tests; `make test-integration` starts temporary RabbitMQ and Dragonfly containers to test two replicas, ASGI WebSocket handshake and reconnect, routing, revocation, leases, and queue cleanup. `make test-all` runs both. `make up` builds the image with `../aiip-kit` as a named BuildKit context and applies the Kubernetes manifests. `make ps`, `make logs`, and `make down` manage the deployment.

Health probes use `GET /health` and `GET /ready`. Prometheus reads
`GET /metrics`. Set `otlp_endpoint` in the config to export traces.
WebSocket uses `GET /ws/v1/events` with the access cookie.

See [docs/endpoints.md](docs/endpoints.md), [docs/design.md](docs/design.md), and [docs/requirements.md](docs/requirements.md).

## Версия сервиса

Версия сервиса берётся из `[project].version` в `pyproject.toml` при запуске.
Тег релиза — `v` и эта версия.
