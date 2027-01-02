# Endpoints

Before upgrade, an exhausted user budget returns HTTP `429` with
`Retry-After` in seconds when HTTP denial is supported. A Dragonfly
failure returns `503`. Browsers should reconnect with backoff.

| Method | Path | Caller | Input / output | Auth | Errors |
|---|---|---|---|---|---|
| WebSocket upgrade | `/ws/v1/events` | browser | Commands and events in `docs/contracts/WEBSOCKET.md` | Allowed `Origin`, signed access cookie, live auth session | Before upgrade: HTTP `503` (empty body) for temporary JWKS failure, `403` for denied access or session limit. After upgrade: `4401` expired/revoked session, `4403` forbidden, `1012` connection lifetime / slow consumer / command overflow |
| GET | `/health` | Kubernetes | `{"status":"ok"}` | none | — |
| GET | `/ready` | Kubernetes | `{"status":"ok"}` or `503` | none | `503` broker or Dragonfly unavailable |
| GET | `/metrics` | Prometheus | Prometheus text | cluster internal | — |

Subscribe commands: investigation requires `investigation_id`, `after_sequence`; project requires `project_id`; inbox uses the JWT user ID. Every command requires `subscription_id` (1–64 chars). A valid subscription gets `subscription.ack`; invalid/forbidden subscriptions get `subscription.error`. Unsubscribe uses the same `subscription_id`.

Investigation subscribe, replay and delivery require `report.read`.
Project subscribe requires `project.read`; on `incidents.live`, only
`incident.created` and `incident.updated` are public project notifications.
All other event types, including Review/AI, additionally require `report.read`,
even on the root project routing key. Rights are rechecked at delivery.

Frames are limited to 4 KiB, subscriptions to 10 per socket, and the outgoing queue to 64 events. The service enforces two sockets per auth session through Dragonfly leases.

Lease loss also closes an established socket with `4403` on renewal. Check
`GET /api/v1/auth/me` before reconnecting. Refresh once on `401`; respect
any revoked project permissions. A restored lease can still pass renewal
if infrastructure exposes a stale snapshot.

Up to 64 commands may wait behind the current command. The next command that cannot fit closes the socket with `1012`. Unconfirmed commands may be lost. Reconnect with backoff, restore desired subscriptions and refresh via REST after each ACK. Browser WebSocket clients cannot read the HTTP status of a failed handshake.

After each project or inbox `subscription.ack`, fetch authoritative state via REST. Repeat on `resync_required` (`gap`, `broker_lost`, `overflow`). Coalesce invalidations during fetch and repeat once if dirty. Resume investigations from the last applied sequence on reconnect. Live revisions stay internal and are not REST cursors.
