# WebSocket API

The Gateway's WebSocket routes. The HTTP API is in [openapi.yaml](openapi.yaml).

## `GET /ws/courier`: a courier's GPS stream

A signed-in courier's app opens this socket and sends its position every
3 seconds. Each point goes to Kafka `courier.gps`, and from there to
Location (SPEC §7.5).

### Connecting

Browsers can't set an `Authorization` header on a WebSocket, and a token in
the URL would end up in access logs. So the token travels in the subprotocol
list:

```
Sec-WebSocket-Protocol: bearer, <token from POST /v1/auth/demo-login>
```

```js
new WebSocket("ws://localhost:8080/ws/courier", ["bearer", token]);
```

The server selects the subprotocol `bearer`. It never echoes the token.

The token is checked before the upgrade. A refused handshake is a plain
HTTP answer with `application/problem+json`:

| Status | When |
|--------|------|
| 401 `unauthenticated` | No `bearer, <token>` pair, or the token is invalid or expired |
| 403 `forbidden` | The token isn't a courier's |
| 403 | The browser's `Origin` isn't allowed (`WS_ORIGIN_PATTERNS`) |

### Client → server

One JSON text frame per point:

```json
{"lat": 50.4501, "lng": 30.5234, "seq": 17, "ts": "2026-12-06T10:00:00Z"}
```

| Field | Meaning |
|-------|---------|
| `lat`, `lng` | Degrees. Required. |
| `seq` | Increases with every point the device sends, starting at 1. Required. Location keeps the point with the highest `seq` and drops late or repeated ones. |
| `ts` | When the reading was taken, RFC 3339. Required. |

The courier is the one in the token. A `courier_id` in the message is ignored.

Points are fire-and-forget: there is no acknowledgement. The server drops,
without closing the socket:

- a message that isn't a well-formed point (bad JSON, a missing field, `seq` < 1);
- a point less than 200 ms after the previous accepted one;
- any point while Kafka is unavailable and the Gateway's buffer is full.

Location then drops points whose values are out of range (see
`proto/deliverit/location/v1/gps.proto`).

### Server → client

There are no messages yet. The server pings every 20s. A client that hasn't
answered within 10s is disconnected. Browsers answer pings automatically.

### Close codes

| Code | Meaning | What the client does |
|------|---------|----------------------|
| 1003 | A binary frame was sent | Fix the client: send JSON text |
| 1009 | A frame was over 1 KiB | Fix the client |
| 1012 | The Gateway is restarting | Reconnect (with backoff) |
| 4001 | The token expired | Log in again, then reconnect |

## `GET /ws/ops`: the ops map's live feed

A signed-in ops user's map opens this socket. It first gets every courier
seen in the last 10 minutes, then, once a second, the positions that changed
and the couriers that went online or offline.

### Connecting

The same as `/ws/courier`: `Sec-WebSocket-Protocol: bearer, <token>`,
checked before the upgrade.

```js
new WebSocket("ws://localhost:8080/ws/ops", ["bearer", token]);
```

| Status | When |
|--------|------|
| 401 `unauthenticated` | No `bearer, <token>` pair, or the token is invalid or expired |
| 403 `forbidden` | The token isn't an ops user's |
| 403 | The browser's `Origin` isn't allowed (`WS_ORIGIN_PATTERNS`) |

### Server → client

JSON text frames. Times are RFC 3339 in UTC with milliseconds. `couriers` and
`events` are always lists, never `null`.

**First frame: `snapshot`.** Every courier Location has seen in the last 10
minutes, most recently seen first.

```json
{
  "type": "snapshot",
  "now": "2026-12-08T10:00:00.000Z",
  "complete": true,
  "truncated": false,
  "couriers": [
    {"courierId": "0193a1b1-0000-7000-8001-000000000007", "lat": 50.4501, "lng": 30.5234,
     "seq": 1765188000000, "ts": "2026-12-08T09:59:58.000Z", "lastSeen": "2026-12-08T09:59:58.120Z"}
  ]
}
```

| Field | Meaning |
|-------|---------|
| `now` | The Gateway's clock when the frame was made |
| `complete` | `false` when Location couldn't answer: the list is then empty, and the updates fill the map within ~5 seconds |
| `truncated` | Location left some couriers out (more than 5,000) |
| `ts` | When the phone took the reading (the phone's clock) |
| `lastSeen` | When the Gateway received the point (the Gateway's clock, like `now`) |

**Then: `update`, at most once a second** when something changed, and **at
least every 5 seconds** even when nothing did (an empty update: `couriers`
and `events` are `[]`). Each courier appears once, with their newest
position since the previous update (Location publishes each courier at most
every 5 seconds). Events come in the order they happened.

```json
{
  "type": "update",
  "now": "2026-12-08T10:00:01.000Z",
  "couriers": [ {"courierId": "…", "lat": 50.45, "lng": 30.52, "seq": 17, "ts": "…", "lastSeen": "…"} ],
  "events": [ {"type": "courier.offline", "courierId": "…", "lastSeen": "2026-12-08T09:58:30.000Z"} ]
}
```

`events[].type` is `courier.online` (GPS arrived for the first time, or
again after the courier was offline) or `courier.offline` (no GPS for 90s).
`lastSeen` is the courier's latest point when it happened.

### Keeping the map right

- **Keep the newest `lastSeen` per courier.** The first update can repeat a
  courier the snapshot already had, and an event can arrive after a newer
  position. Ignore anything older than what you have.
- **Colour couriers by age**, `now − lastSeen`, using the latest frame's
  `now`: under 30s live, under 90s suspect, after that offline. Both times
  are the Gateway's, so the browser's own clock doesn't matter. Because an
  update comes at least every 5 seconds, ages keep growing even when no
  positions arrive (during a Redis or Location outage, couriers turn
  suspect, then offline). An event makes the change show at once rather
  than at the next frame.
- **No frame for 10 seconds means the feed is dead:** close the socket and
  reconnect.
- **On reconnect, start over.** Positions are never replayed (SPEC §7.6):
  the new socket's snapshot replaces everything.

### Client → server

Nothing. Anything the client sends is read and ignored (frames over 1 KiB
still close the socket with 1009). The server pings every 20s, as on
`/ws/courier`.

### Close codes

| Code | Meaning | What the client does |
|------|---------|----------------------|
| 1009 | A frame was over 1 KiB | Fix the client |
| 1012 | The Gateway is restarting | Reconnect (with backoff) |
| 1013 | The client kept reading but fell more than 8 seconds behind | Reconnect: the new snapshot catches it up |
| 1006 (no close frame) | The connection broke, or the client stopped reading altogether (a frame couldn't be written for 5 seconds) | Reconnect with backoff |
| 4001 | The token expired | Log in again, then reconnect |
