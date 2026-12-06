#!/usr/bin/env bash
# One purchase through the deployed system: listing, checkout, saga, Kafka, feed. Expects the ports of kind-cluster.yaml.
set -euo pipefail
L=http://localhost:8081 O=http://localhost:8082 P=http://localhost:8083 F=http://localhost:8084
json() { sed -nE "s/.*\"$1\":\"([^\"]*)\".*/\1/p"; }
uuid() { cat /proc/sys/kernel/random/uuid 2>/dev/null || powershell -NoProfile -Command '[guid]::NewGuid().ToString()'; }

seller=$(uuid) buyer=$(uuid) follower=$(uuid)
curl -fsS -X PUT "$P/admin/behaviour" -H 'Content-Type: application/json' \
  -d '{"latencyMs":0,"failureRate":0,"timeoutRate":0,"timeoutCharges":true,"unavailable":false,"hangForMs":30000}' >/dev/null
curl -fsS -X POST "$F/users/$follower/follows/$seller" >/dev/null
listing=$(curl -fsS -X POST "$L/listings" -H 'Content-Type: application/json' \
  -d "{\"sellerId\":\"$seller\",\"title\":\"Smoke test\",\"description\":\"kind\",\"price\":10,\"currency\":\"EUR\"}" | json id)
order=$(curl -fsS -X POST "$O/checkout" -H 'Content-Type: application/json' -H "Idempotency-Key: $(uuid)" \
  -d "{\"listingId\":\"$listing\",\"buyerId\":\"$buyer\"}" | json id)
echo "listing $listing, order $order"

for _ in $(seq 60); do
  status=$(curl -fsS "$O/orders/$order" | json status)
  [[ "$status" =~ ^(PENDING|PAYMENT_UNKNOWN)$ ]] || break
  sleep 1
done
listingStatus=$(curl -fsS "$L/listings/$listing" | json status)
echo "order $status, listing $listingStatus"
[[ "$status" == CONFIRMED && "$listingStatus" == SOLD ]]

for _ in $(seq 60); do
  feed=$(curl -fsS "$F/users/$follower/feed")
  [[ "$feed" == *SOLD* ]] && break
  sleep 1
done
[[ "$feed" == *SOLD* ]] || { echo "the sale did not reach the follower's feed: $feed"; exit 1; }
echo "SMOKE TEST OK: purchase confirmed, listing sold, follower's feed updated"
