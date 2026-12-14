# Design

## Dishka and the replica lifecycle

`src/main.py` assembles FastAPI and starts RabbitMQ delivery after validating
configuration. Dishka owns the HTTP and Dragonfly clients, broker, binding
service and WebSocket services at application scope. A WebSocket gets the
shared `SocketService`; the connection and its subscriptions carry their own
state. `SubscriptionService` handles access, replay and delivery, while
`BindingService` reference-counts keys and restores the active bindings after
a reconnect. The lifespan closes the container and tracing on shutdown or
failed startup. Realtime has no database or unit of work.

## 2026-11-16: replica-owned live subscriptions

The service has no DB. A RabbitMQ classic queue is server-named, exclusive, auto-delete, 1000 messages / 4 MiB, TTL 30 seconds, drop-head. Each replica binds its own queue to `incidents.live`, `content.live`, and `notifications.live` only for subscriptions on that replica. It binds `control.#` from `auth.live` and `projects.live` at startup. Reference counts keep a shared key bound once; unbind is delayed 20 seconds after the final subscriber disconnects.

For an investigation, realtime forwards the user's `access_token` cookie to `incidents` for project lookup and paginated replay. It checks `report.read`, registers the local buffer, binds the key and awaits broker confirmation, fetches events after the client's sequence, merges buffered live events by sequence, then sends `subscription.ack`. Access to investigation events through a project subscription also requires `report.read`. A gap stops the subscription. The client can reconnect and replay from its last applied sequence. Project events have no global sequence and trigger a REST refresh.

JWTs are checked locally against auth JWKS and a live auth session key. Project rights use `aiip-kit`'s `DragonflyAccessChecker`, with a service-token-backed fallback to `projects`. Rights are checked on subscribe, delivery, and every five seconds. Control events close affected sockets early. Dragonfly Lua keeps at most two active leases per session; every five seconds renews the connection lease. Sockets last 30–60 minutes with jitter. Loss of the broker sends `resync_required` and recreates the queue and bindings.

Investigation replay checks the session and project right after fetching each page, before queuing its events. Replay waits for room in the bounded outgoing queue; a stalled sender triggers reconnect. A failed bind releases only bindings that were confirmed. `control.member.removed` and `control.role.changed` target the named user; `control.project.deleting` closes every subscriber of the project. Lease renewal rejects an entry whose own expiry has passed, even if the sorted-set key still exists.

The live routing keys follow `backend/messaging.md`: `project.<project_id>`, `project.<project_id>.investigation.<investigation_id>`, and `user.<user_id>` on `*.live`. Realtime declares these exchanges as durable topic exchanges and restores the public event type and project ID from the envelope. Investigation events preserve the type carried in their inner payload.

Alternative considered: a shared queue across replicas. That would load-balance each event to one replica and miss sockets on the others. A durable queue per replica would keep stale queues after crashes and accumulate events with no clients. Exclusive auto-delete queues match the live/replay contract.

## 2026-12-14: local fan-out

The replica indexes subscriptions by exact route before binding, so a live
event during replay reaches its buffer. A descendant also looks up its project
root. Each candidate must still match the exchange and binding. Detaching a
subscription removes it before unbind; delivery checks its identity again
after I/O because the socket may have reused the subscription ID.

Callbacks for one exchange and routing key run in order. Each processes up
to eight subscriptions concurrently, waiting for the group before continuing.
With the default prefetch of eight this bounds live fan-out at 64 concurrent
checks per replica. A full local queue closes only its socket. Project delivery
uses the session check and permissions from the same `DragonflyAccessChecker`
grant, including `report.read` filtering. Inbox still checks the session
directly. No grant is retained between deliveries.

## Open integration points

Report access is enforced by both route and event type: a project socket
without `report.read` receives only `incident.created` and `incident.updated`
from `incidents.live`. Review/AI material on a root project route does not
bypass the check. Permission revocation stops report delivery without
preventing ordinary project notifications. RT-019 covers root and descendant
routes and revocation.

The current implementation expects auth and projects to issue service credentials. A temporary two-replica RabbitMQ/Dragonfly integration test verifies separate queues, routing, control revocation, lease limits, and queue auto-delete. The same test drives `/ws/v1/events` through ASGI with a signed cookie and allowed Origin, checks rejected handshakes, subscribes, receives the ack and a live event, disconnects, and reconnects. A reverse-proxy network handshake and deployment in k3d remain to be run. The `EventsPage.next_cursor` signals that replay must continue from the last returned sequence. Requests use the supported maximum of 100 events per page.

Live queue overflow at the broker uses drop-head. RabbitMQ silently removes the oldest queued messages; the consumer receives neither a gap marker nor an overflow notification. Investigation sequence gaps trigger `resync_required`. Project and inbox events have no stream sequence or revision, so a delivered event cannot prove that earlier events were missed, and loss of the final event can leave the browser stale indefinitely while the socket stays connected. `resync_required` covers detected broker disconnection and gateway buffer overflow, not broker-side drop-head. Clients must periodically re-fetch project lists and inbox counts through the owners' REST endpoints even while connected; reconnect and broker-loss re-fetches are additional recovery points. A reliable on-demand gap detector requires a monotonic stream revision in those producer contracts (or an explicit broker overflow signal), which realtime cannot synthesize from the current messages.
