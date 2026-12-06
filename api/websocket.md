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
