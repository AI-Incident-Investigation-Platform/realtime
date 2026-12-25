# Endpoints

| Method | Path | Caller | Input / output | Auth | Errors |
|---|---|---|---|---|---|
| WebSocket upgrade | `/ws/v1/events` | browser | Commands and events in `docs/contracts/WEBSOCKET.md` | Allowed `Origin`, signed access cookie, live auth session | `4401` invalid/expired token, `4403` forbidden/revoked access or session connection limit, `1012` connection lifetime / slow consumer |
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

After each project or inbox `subscription.ack`, fetch authoritative state via REST. Repeat on `resync_required` (`gap`, `broker_lost`, `overflow`). Coalesce invalidations during fetch and repeat once if dirty. Resume investigations from the last applied sequence on reconnect. Live revisions stay internal and are not REST cursors.
