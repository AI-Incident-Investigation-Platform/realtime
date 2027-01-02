# Requirements trace

| Requirement | Source | Status |
|---|---|---|
| `/ws/v1/events` access-cookie handshake, allowed Origin, project/investigation subscriptions, replay and ack | `docs/contracts/WEBSOCKET.md`, `backend/services/realtime.md` RT-1 | Implemented; ASGI project handshake/reconnect and live broker routing integration tested; investigation replay unit tested; reverse proxy and live incidents API not tested |
| Inbox subscription and `resync_required` | `backend/services/realtime.md` RT-1/RT-2 | Gateway compares producer markers on lease renewal. UI must fetch after ACK and resync, and reconnect on disconnection. |
| Per-replica exclusive queue, routing-key bindings, delayed unbind | `backend/messaging.md`, `backend/services/realtime.md` | Implemented; two-replica broker routing and auto-delete integration tested; delayed unbind unit tested |
| Rights checks, control revocation, Dragonfly leases, socket limits | `backend/services/realtime.md` RT-2 | Implemented; rights, cross-replica control revocation, and live Dragonfly leases tested; full WebSocket limits unit tested in part |
| Metrics, traces, structured logs | `.codex/docs/SYSTEM.md` | HTTP metrics, JSON logs and optional OTLP tracing implemented. Collector export and k3d scrape still need verification |
| K8s deployment, route, two replicas | `backend/tasks.md`, `docs/05_BACKEND.md` | One replica at idle, two under load. WebSocket delivery through Traefik verified on one replica; automatic scale-out with open sockets still needs verification. |

Live exchanges and WebSocket events follow the updated `backend/services/realtime.md` and `backend/messaging.md`. Unit tests cover envelope formatting and access to investigation events via project subscriptions.

Report material on `incidents.live` is guarded by both route and event type:
root project routing keys do not expose Review/AI without `report.read`.
RT-019 covers root/descendant routes and permission revocation; RT-020
covers revocation during replay fetch. `make check` and `make test-all`
pass (31 tests). Gateway/proxy and live incidents integration are not
covered by these results.
