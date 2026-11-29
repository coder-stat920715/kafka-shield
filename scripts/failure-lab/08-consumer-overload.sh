#!/usr/bin/env bash
# Scenario 8: produce faster than one consumer instance can process, watch lag, then add a second instance.
# Prerequisites: producer on :8081, consumer on :8082. Start a second consumer in another terminal when prompted:
#   SERVER_PORT=8092 java -jar payment-consumer-service/target/payment-consumer-service-0.1.0-SNAPSHOT.jar
# Records timings only; nothing here is a benchmark result until you run it and keep the output.
set -uo pipefail
cd "$(dirname "$0")/../.."
TOKEN=$(python3 scripts/dev-token.py VIEWER)
COUNT=${COUNT:-100000}
lag() { curl -fsS -H "Authorization: Bearer $TOKEN" localhost:8082/api/v1/consumer/lag |
  python3 -c "import sys,json; print(sum(p['lag'] for p in json.load(sys.stdin) if p['topic']=='payment-events'))"; }

start=$(date +%s)
curl -fsS -X POST localhost:8081/api/v1/payments/bulk -H 'Content-Type: application/json' \
  -d "{\"count\": $COUNT}" ; echo
echo "time_s,lag"
while true; do
  now=$(date +%s); l=$(lag)
  echo "$((now - start)),$l"
  if [ "$((now - start))" -gt 20 ] && [ "$l" = "0" ]; then break; fi
  [ "$((now - start))" -eq 30 ] && echo "# 30s: start a second consumer instance now (see header)"
  sleep 5
done
echo "drained in $(( $(date +%s) - start )) s"
