#!/usr/bin/env bash
# End-to-end smoke test against the running stack (`make up`, then `make smoke`).
#
# It checks the whole walking skeleton, not just "the API answers":
#   1. the Gateway becomes ready;
#   2. a real search returns the 10 seeded restaurants, nearest first;
#   3. bad input is a 400 problem+json, not a 500;
#   4. demo login gives a token the Gateway accepts, and no token is a 401;
#   5. a customer reads a menu and places an order; 10 racing duplicates with
#      one Idempotency-Key make ONE order and ONE order.placed event in Kafka;
#      key reuse is a 422; another customer can't see the order; the payment
#      worker gets it paid (AWAITING_RESTAURANT, order.payment_authorized);
#      the customer cancels it (twice: the repeat is a replay), and the
#      worker voids its payment (order.cancelled, payment VOIDED);
#   6. the search request is ONE trace in Tempo: gateway → order → postgres,
#      and the order's trace runs on through Kafka to the worker and Payment;
#   7. its log lines from both services are in Loki, linked by trace ID;
#   8. a fake courier (simulator/cmd/fakecourier) streams GPS over the
#      WebSocket: Location stores it (GetPosition, NearbyCouriers), fans it out
#      on Redis Pub/Sub, drops a stale point, and announces courier.online;
#   9. the web app serves /login and /ops, and its /v1 proxy reaches the
#      Gateway (the demo users come back through it).
#
# Needs curl, jq and Go. Exits non-zero, with the reason, on the first failure.
set -euo pipefail

GATEWAY=${GATEWAY_URL:-http://localhost:8080}
PAYMENT=${PAYMENT_URL:-http://localhost:8082}
LOCATION=${LOCATION_URL:-http://localhost:8083}
GRAFANA=${GRAFANA_URL:-http://localhost:3000}
WEB=${WEB_URL:-http://localhost:3001}
TEMPO="$GRAFANA/api/datasources/proxy/uid/tempo"
LOKI="$GRAFANA/api/datasources/proxy/uid/loki"

pass() { printf '  \033[32m✓\033[0m %s\n' "$*"; }
fail() { printf '  \033[31m✗ %s\033[0m\n' "$*" >&2; exit 1; }
step() { printf '\n%s\n' "$*"; }

# retry SECONDS CMD...: run CMD every second until it succeeds or time runs out.
retry() {
  local deadline=$((SECONDS + $1)); shift
  until "$@" >/dev/null 2>&1; do
    ((SECONDS < deadline)) || return 1
    sleep 1
  done
}

root=$(cd "$(dirname "$0")/.." && pwd)
compose() { docker compose -f "$root/deploy/compose/docker-compose.yml" "$@"; }

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

# ── 1 ──────────────────────────────────────────────────────────────────────
step "1. Gateway is ready"
retry 60 curl -fsS "$GATEWAY/readyz" || fail "$GATEWAY/readyz not 200 within 60s"
pass "GET /readyz → 200"

# ── 2 ──────────────────────────────────────────────────────────────────────
step "2. Search near Kyiv centre"
status=$(curl -sS -o "$tmp/body.json" -D "$tmp/headers" -w '%{http_code}' \
  "$GATEWAY/v1/restaurants?near=50.4501,30.5234")
[[ $status == 200 ]] || fail "status $status, want 200: $(cat "$tmp/body.json")"
count=$(jq '.restaurants | length' "$tmp/body.json")
[[ $count == 10 ]] || fail "$count restaurants, want the 10 seeded"
jq -e '[.restaurants[].distanceKm] | . == sort' "$tmp/body.json" >/dev/null || fail "results not nearest first"
header() { awk -v h="$1" -F': ' 'tolower($1) == tolower(h) { sub(/\r$/, "", $2); print $2 }' "$tmp/headers"; }
trace_id=$(header X-Trace-Id)
[[ $trace_id =~ ^[0-9a-f]{32}$ ]] || fail "no X-Trace-Id header (got '$trace_id')"
[[ -n $(header X-Request-Id) ]] || fail "no X-Request-Id header"
pass "200, 10 restaurants, nearest first (nearest: $(jq -r '.restaurants[0].name' "$tmp/body.json"))"
pass "trace $trace_id"

# ── 3 ──────────────────────────────────────────────────────────────────────
step "3. Bad input is a 400 problem, never a 500"
status=$(curl -sS -o "$tmp/bad.json" -D "$tmp/bad.headers" -w '%{http_code}' "$GATEWAY/v1/restaurants?near=abc")
[[ $status == 400 ]] || fail "near=abc: status $status, want 400"
grep -qi '^content-type: application/problem+json' "$tmp/bad.headers" || fail "near=abc: not application/problem+json"
[[ $(jq -r .code "$tmp/bad.json") == invalid_argument ]] || fail "near=abc: code $(jq -r .code "$tmp/bad.json"), want invalid_argument"
pass "near=abc → 400 invalid_argument (problem+json)"

# ── 4 ──────────────────────────────────────────────────────────────────────
step "4. Demo login and token check"
customer=0193a1b1-0000-7000-8000-0000000000c1 # Olena, a seeded demo customer
status=$(curl -sS -o "$tmp/login.json" -w '%{http_code}' -H 'Content-Type: application/json' \
  -d "{\"userId\":\"$customer\"}" "$GATEWAY/v1/auth/demo-login")
[[ $status == 200 ]] || fail "demo-login: status $status, want 200: $(cat "$tmp/login.json")"
token=$(jq -r .token "$tmp/login.json")
[[ -n $token && $token != null ]] || fail "demo-login: no token in the response"
pass "POST /v1/auth/demo-login → 200, token for $(jq -r .user.name "$tmp/login.json")"
status=$(curl -sS -o "$tmp/me.json" -w '%{http_code}' -H "Authorization: Bearer $token" "$GATEWAY/v1/auth/me")
[[ $status == 200 ]] || fail "me with token: status $status, want 200"
[[ $(jq -r .role "$tmp/me.json") == customer ]] || fail "me: role $(jq -r .role "$tmp/me.json"), want customer"
pass "GET /v1/auth/me with the token → 200, role customer"
status=$(curl -sS -o "$tmp/anon.json" -w '%{http_code}' "$GATEWAY/v1/auth/me")
[[ $status == 401 ]] || fail "me without token: status $status, want 401"
[[ $(jq -r .code "$tmp/anon.json") == unauthenticated ]] || fail "me without token: code $(jq -r .code "$tmp/anon.json"), want unauthenticated"
pass "GET /v1/auth/me without a token → 401 unauthenticated"

# ── 5 ──────────────────────────────────────────────────────────────────────
step "5. Menu, order, and idempotency under racing duplicates"
restaurant=0193a1b0-0000-7000-8000-000000000001 # Khreshchatyk Kitchen
chicken=0193a1b2-0000-7000-8000-000000000101
status=$(curl -sS -o "$tmp/menu.json" -w '%{http_code}' "$GATEWAY/v1/restaurants/$restaurant/menu")
[[ $status == 200 ]] || fail "menu: status $status, want 200"
[[ $(jq '.items | length' "$tmp/menu.json") == 3 ]] || fail "menu: $(jq '.items | length' "$tmp/menu.json") items, want 3"
pass "GET menu → 200, 3 items"

order_body() { # $1 = quantity
  printf '{"restaurantId":"%s","items":[{"menuItemId":"%s","quantity":%s}],"delivery":{"lat":50.4501,"lng":30.5234,"address":"Khreshchatyk 22"}}' \
    "$restaurant" "$chicken" "$1"
}
place() { # $1 = key, $2 = quantity, $3 = output file (headers in $3.headers); prints the status
  curl -sS -o "$3" -D "$3.headers" -w '%{http_code}' -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
    -H "Idempotency-Key: $1" -d "$(order_body "$2")" "$GATEWAY/v1/orders"
}
key="smoke-$(date +%s%N)"
for i in $(seq 1 10); do place "$key" 2 "$tmp/race-$i.json" > "$tmp/race-$i.status" & done
wait
for i in $(seq 1 10); do
  [[ $(cat "$tmp/race-$i.status") == 202 ]] || fail "racing duplicate $i: status $(cat "$tmp/race-$i.status"), want 202"
done
ids=$(jq -r .id "$tmp"/race-*.json | sort -u)
[[ $(wc -l <<< "$ids") == 1 ]] || fail "10 duplicates made $(wc -l <<< "$ids") orders: $ids"
order_id=$ids
[[ $(jq -r .status "$tmp/race-1.json") == PENDING_PAYMENT ]] || fail "order status $(jq -r .status "$tmp/race-1.json"), want PENDING_PAYMENT"
pass "10 racing POSTs with one Idempotency-Key → all 202, one order ($order_id)"
# The one response that created the order (not a replay) carries the trace
# that should continue into Kafka (checked in step 6).
for i in $(seq 1 10); do
  if ! grep -qi '^idempotent-replayed:' "$tmp/race-$i.json.headers"; then
    place_trace=$(awk -F': ' 'tolower($1) == "x-trace-id" { sub(/\r$/, "", $2); print $2 }' "$tmp/race-$i.json.headers")
  fi
done
[[ ${place_trace:-} =~ ^[0-9a-f]{32}$ ]] || fail "no non-replayed response with an X-Trace-Id among the 10"

status=$(place "$key" 3 "$tmp/reuse.json")
[[ $status == 422 && $(jq -r .code "$tmp/reuse.json") == idempotency_key_reused ]] || fail "key reuse: status $status, want 422 idempotency_key_reused"
pass "same key, different quantity → 422 idempotency_key_reused"

status=$(curl -sS -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $token" "$GATEWAY/v1/orders/$order_id")
[[ $status == 200 ]] || fail "own order: status $status, want 200"
other=$(curl -sS -H 'Content-Type: application/json' -d '{"userId":"0193a1b1-0000-7000-8000-0000000000c2"}' "$GATEWAY/v1/auth/demo-login" | jq -r .token)
status=$(curl -sS -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $other" "$GATEWAY/v1/orders/$order_id")
[[ $status == 404 ]] || fail "another customer's order: status $status, want 404"
pass "GET the order: 200 for its customer, 404 for another"

# The outbox relay publishes order.placed to Kafka (key = order ID), once.
# Read the topic from inside the broker container; the relay may need a moment.
kafka_events() {
  docker compose -f "$(dirname "$0")/../deploy/compose/docker-compose.yml" exec -T kafka \
    /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders.events \
    --from-beginning --timeout-ms 5000 \
    --property print.key=true --property print.headers=true --property print.value=false 2>/dev/null \
    | grep -F "$order_id" > "$tmp/events" || true
  [[ -s "$tmp/events" ]]
}
retry 20 kafka_events || fail "no orders.events record with key $order_id within 20s"
placed=$(grep -c 'event-type:order.placed' "$tmp/events" || true)
[[ $placed == 1 ]] || fail "$placed order.placed records for order $order_id; want exactly 1"
pass "orders.events has exactly one order.placed record, key $order_id"

# The payment worker consumes order.placed and Payment authorizes the order.
order_status() {
  curl -fsS -H "Authorization: Bearer $token" "$GATEWAY/v1/orders/$order_id" | jq -r .status
}
order_paid() { [[ $(order_status) == AWAITING_RESTAURANT ]]; }
retry 20 order_paid || fail "order $order_id is $(order_status) after 20s; want AWAITING_RESTAURANT (paid)"
paid_event() { kafka_events && grep -q 'event-type:order.payment_authorized' "$tmp/events"; }
retry 20 paid_event || fail "no order.payment_authorized record for $order_id within 20s"
pass "the payment worker got it paid: AWAITING_RESTAURANT, order.payment_authorized in Kafka"

cancel() { # $1 = output file (headers in $1.headers); prints the status
  curl -sS -o "$1" -D "$1.headers" -w '%{http_code}' -X POST -H "Authorization: Bearer $token" \
    -H "Idempotency-Key: cancel-$order_id" "$GATEWAY/v1/orders/$order_id/cancel"
}
status=$(cancel "$tmp/cancel.json")
[[ $status == 200 && $(jq -r .status "$tmp/cancel.json") == CANCELLED ]] || fail "cancel: status $status, want 200 CANCELLED: $(cat "$tmp/cancel.json")"
status=$(cancel "$tmp/cancel2.json")
[[ $status == 200 ]] && grep -qi '^idempotent-replayed: true' "$tmp/cancel2.json.headers" || fail "repeated cancel: status $status, want 200 with Idempotent-Replayed: true"
pass "POST /cancel → 200 CANCELLED; the repeat → 200, Idempotent-Replayed"
cancelled_event() { kafka_events && grep -q 'event-type:order.cancelled' "$tmp/events"; }
retry 20 cancelled_event || fail "no order.cancelled record for $order_id within 20s"
cancelled=$(grep -c 'event-type:order.cancelled' "$tmp/events" || true)
[[ $cancelled == 1 ]] || fail "$cancelled order.cancelled records; want exactly 1 (the repeat must write nothing)"
# Ask Payment directly (its Connect port is published for debugging).
payment_status() {
  curl -fsS -H 'Content-Type: application/json' -d "{\"orderId\":\"$order_id\"}" \
    "$PAYMENT/deliverit.payment.v1.PaymentService/GetPayment" | jq -r .payment.status
}
payment_voided() { [[ $(payment_status) == PAYMENT_STATUS_VOIDED ]]; }
retry 20 payment_voided || fail "payment of $order_id is $(payment_status) after 20s; want PAYMENT_STATUS_VOIDED"
pass "one order.cancelled in Kafka, and the worker voided the payment (VOIDED)"

# ── 6 ──────────────────────────────────────────────────────────────────────
step "6. One trace in Tempo: gateway → order → postgres"
# Spans are exported in batches every few seconds: poll until all are there.
# Each span as "service|kind|name" (first line of the name: SQL spans are
# named after the query).
spans_of_trace() {
  curl -fsS "$TEMPO/api/traces/$trace_id" | jq -r '
    .batches[]
    | (.resource.attributes[] | select(.key == "service.name") | .value.stringValue) as $svc
    | .scopeSpans[].spans[]
    | "\($svc)|\(.kind)|\(.name | split("\n")[0])"' > "$tmp/spans"
}
has_span() { grep -qxF "$1" "$tmp/spans"; }
trace_complete() {
  spans_of_trace &&
    has_span "gateway|SPAN_KIND_SERVER|GET /v1/restaurants" &&
    has_span "gateway|SPAN_KIND_CLIENT|deliverit.order.v1.OrderService/ListRestaurants" &&
    has_span "order|SPAN_KIND_SERVER|deliverit.order.v1.OrderService/ListRestaurants" &&
    has_span "order|SPAN_KIND_CLIENT|SELECT"
}
if ! retry 30 trace_complete; then
  echo "    spans found:" >&2; sed 's/^/      /' "$tmp/spans" >&2 2>/dev/null || true
  fail "trace $trace_id incomplete in Tempo after 30s"
fi
pass "gateway  SERVER  GET /v1/restaurants"
pass "gateway  CLIENT  OrderService/ListRestaurants"
pass "order    SERVER  OrderService/ListRestaurants"
pass "order    CLIENT  SELECT (postgres)"

# The place-order request's trace continues through the outbox into Kafka.
search_trace=$trace_id
trace_id=$place_trace
place_trace_complete() {
  spans_of_trace &&
    has_span "gateway|SPAN_KIND_SERVER|POST /v1/orders" &&
    has_span "order|SPAN_KIND_SERVER|deliverit.order.v1.OrderService/PlaceOrder" &&
    has_span "order|SPAN_KIND_PRODUCER|orders.events publish" &&
    has_span "order|SPAN_KIND_CONSUMER|orders.events process" &&
    has_span "order|SPAN_KIND_CLIENT|deliverit.payment.v1.PaymentService/Authorize" &&
    has_span "payment|SPAN_KIND_SERVER|deliverit.payment.v1.PaymentService/Authorize"
}
if ! retry 30 place_trace_complete; then
  echo "    spans found:" >&2; sed 's/^/      /' "$tmp/spans" >&2 2>/dev/null || true
  fail "place-order trace $trace_id incomplete after 30s (want Kafka publish, consume and Payment spans)"
fi
trace_id=$search_trace
pass "order    PRODUCER orders.events publish (same trace as POST /v1/orders)"
pass "order    CONSUMER orders.events process → payment SERVER PaymentService/Authorize"

# ── 7 ──────────────────────────────────────────────────────────────────────
step "7. Logs in Loki, linked to the trace"
logs_of_trace() {
  local now; now=$(date +%s)
  curl -fsS -G "$LOKI/loki/api/v1/query_range" \
    --data-urlencode "query={service_name=~\"gateway|order\"} | trace_id=\"$trace_id\"" \
    --data-urlencode "start=$((now - 600))000000000" \
    --data-urlencode "end=$((now + 60))000000000" \
    | jq -r '.data.result[].stream.service_name' | sort -u > "$tmp/log_services"
}
logs_complete() { logs_of_trace && grep -qx gateway "$tmp/log_services" && grep -qx order "$tmp/log_services"; }
retry 30 logs_complete || fail "no log lines for trace $trace_id from both services in Loki after 30s (found: $(tr '\n' ' ' < "$tmp/log_services" 2>/dev/null))"
pass "gateway and order log lines carry trace_id=$trace_id"

# ── 8 ──────────────────────────────────────────────────────────────────────
step "8. Courier GPS: stored, fanned out, de-duplicated, announced"
courier_id=0193a1b1-0000-7000-8000-0000000000b2 # Iryna, a demo courier (b1 is left for demos by hand)
fakecourier() { (cd "$root" && go run ./simulator/cmd/fakecourier -gateway "$GATEWAY" -courier "$courier_id" "$@"); }
location() { # $1 = RPC, $2 = JSON request
  curl -fsS -H 'Content-Type: application/json' -d "$2" "$LOCATION/deliverit.location.v1.LocationService/$1"
}
stored_seq() { location GetPosition "{\"courierId\":\"$courier_id\"}" | jq -r .position.seq; }

# Listen on the courier's channel before it sends anything (timeout ends it).
compose exec -T redis timeout 30 redis-cli SUBSCRIBE "pos.courier.$courier_id" > "$tmp/pubsub" 2>&1 &
subscribed() { grep -qx subscribe "$tmp/pubsub"; }
retry 10 subscribed || fail "redis-cli SUBSCRIBE pos.courier.$courier_id didn't start within 10s"

fakecourier -points 3 -every 1s -from 50.4501,30.5234 > "$tmp/courier.out" 2>&1 ||
  fail "fakecourier failed: $(cat "$tmp/courier.out")"
last_seq=$(sed -n 's/.*last seq \([0-9]*\),.*/\1/p' "$tmp/courier.out" | tail -1)
[[ $last_seq =~ ^[0-9]+$ ]] || fail "no summary line from fakecourier: $(cat "$tmp/courier.out")"
pass "fakecourier sent 3 points over /ws/courier (last seq $last_seq)"

seq_is_last() { [[ $(stored_seq) == "$last_seq" ]]; }
retry 10 seq_is_last || fail "GetPosition seq $(stored_seq) after 10s; want $last_seq"
pass "GetPosition → the latest point (seq $last_seq)"
nearby=$(location NearbyCouriers '{"lat":50.4501,"lng":30.5234,"radiusM":1000}')
jq -e --arg id "$courier_id" 'any(.couriers[]; .position.courierId == $id)' <<< "$nearby" >/dev/null ||
  fail "NearbyCouriers within 1 km doesn't list $courier_id: $nearby"
pass "NearbyCouriers within 1 km lists the courier"

fakecourier -points 1 -seq 1 > "$tmp/stale.out" 2>&1 || fail "fakecourier (stale point) failed: $(cat "$tmp/stale.out")"
sleep 3 # time for the point to reach Location, which must drop it
[[ $(stored_seq) == "$last_seq" ]] || fail "a point with seq 1 replaced seq $last_seq; stale points must be dropped"
pass "a stale point (seq 1) was dropped: still seq $last_seq"

messages=$(grep -cx message "$tmp/pubsub" || true)
((messages >= 1)) || fail "no message on Redis channel pos.courier.$courier_id"
pass "Redis Pub/Sub pos.courier.<id> got $messages message(s) (throttled to ≤ 1/s)"

courier_events() {
  compose exec -T kafka \
    /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic couriers.events \
    --from-beginning --timeout-ms 5000 \
    --property print.key=true --property print.headers=true --property print.value=false 2>/dev/null \
    | grep -F "$courier_id" > "$tmp/courier_events" || true
  grep -q 'event-type:courier.online' "$tmp/courier_events"
}
# The sweeper ticks every 2s. On a second smoke run the courier is already
# live, and the earlier run's record is the one found.
retry 15 courier_events || fail "no courier.online record with key $courier_id in couriers.events within 15s"
pass "couriers.events has courier.online for the courier"

# ── 9 ──────────────────────────────────────────────────────────────────────
step "9. Web app"
for page in /login /ops; do
  status=$(curl -sS -o /dev/null -w '%{http_code}' "$WEB$page")
  [[ $status == 200 ]] || fail "GET $WEB$page → $status, want 200"
done
pass "GET /login and /ops → 200"
users=$(curl -fsS "$WEB/v1/auth/demo-users") || fail "GET $WEB/v1/auth/demo-users failed"
jq -e '.users | any(.name == "Ops desk" and .role == "ops")' <<<"$users" >/dev/null ||
  fail "the web app's /v1 proxy didn't return the Ops desk user: $users"
pass "/v1/auth/demo-users through the web app lists Ops desk (the proxy reaches the Gateway)"

printf '\n\033[32mSmoke test passed.\033[0m Open the trace: %s/explore (Tempo, trace ID %s)\n' "$GRAFANA" "$trace_id"
