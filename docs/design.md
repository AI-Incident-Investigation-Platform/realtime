# Design

Traefik limits handshakes to 200/s per IP with a burst of 400 (2027-01-02).
After session validation, each handshake spends one of 20 user tokens
in Dragonfly (refill 2/s) before acquiring a lease. Existing per-session
connection limits still apply.

## Scaling (2027-01-02)

KEDA keeps 1–2 replicas. A pod requests 75m CPU and 112Mi and is limited
to 350m and 224Mi. The local 24-socket run reached 85Mi working set.
Scale at 175m CPU or when any pod exceeds 144Mi working set.
The memory query returns 1 or 0. At a target of 0.5 this asks for two
replicas under pressure and allows a return to one when both are idle.
The HTTP gauge excludes WebSockets. Existing sockets stay on their original
pod; only new connections can use a newly started replica. A five-minute
scale-down window limits reconnects during short traffic dips.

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

## 2026-12-23: socket shutdown

The supervisor waits for task completion or a close signal. Shutting down the
bounded queue wakes an idle sender immediately. Revocation discards queued
events and cancels a blocked sender; normal shutdown allows a bounded drain.
This replaces periodic task and queue checks. Lease renewal, permission
checks and heartbeats keep their independent deadlines.

## 2026-12-31: handshake denial and command overflow

Only a required JWKS fetch can trigger HTTP 503 on timeout, network or
remote protocol failure, or HTTP 5xx. Uvicorn supports the ASGI
`websocket.http.response` extension for an empty denial before lease
acquisition. Without it, pre-accept close denies upgrade with HTTP 403.

The reader never waits for space behind a blocked subscription: waiting
would also hide disconnect. A nonblocking enqueue preserves FIFO for 64
waiting commands. Overflow signals 1012 through the existing supervisor,
which cancels pending work before subscription and lease cleanup.
Revocation takes priority.

## Open integration points

Report access is enforced by both route and event type: a project socket
without `report.read` receives only `incident.created` and `incident.updated`
from `incidents.live`. Review/AI material on a root project route does not
bypass the check. Permission revocation stops report delivery without
preventing ordinary project notifications. RT-019 covers root and descendant
routes and revocation.

The current implementation expects auth and projects to issue service credentials. A temporary two-replica RabbitMQ/Dragonfly integration test verifies separate queues, routing, control revocation, lease limits, and queue auto-delete. The same test drives `/ws/v1/events` through ASGI with a signed cookie and allowed Origin, checks rejected handshakes, subscribes, receives the ack and a live event, disconnects, and reconnects. A reverse-proxy network handshake and deployment in k3d remain to be run. The `EventsPage.next_cursor` signals that replay must continue from the last returned sequence. Requests use the supported maximum of 100 events per page.

Redis route revisions detect silent drop-head and TTL losses. Read the initial marker after binding and before ACK/replay. Compare the AMQP revision for each exact route (including the parent marker for investigation children) and compare again inside the existing lease renewal Lua call.

The marker is advanced before broker publication. A mismatch at renewal records the subscription's local revision. If delivery has made no progress and the next renewal still finds a mismatch, request resync. This state belongs to one subscription and cannot carry over to a replacement with the same ID. A gap between received revisions still triggers immediate resync. Reordering and unconfirmed attempts can cause conservative resync. A revision is not a commit sequence.

Lost broker connections close sockets with 1012 so REST refresh occurs after binding again. Markers expire after two hours, longer than the socket lifetime. Detection assumes all publishers participate and Dragonfly retains the markers; disconnected clients must reconnect and fetch after ACK.
