#!/usr/bin/env bash
# Phase 3 acceptance checks for the 3-broker cluster. Requires Docker Compose v2 and a filled-in .env.
# Run from the repository root:  scripts/verify-infrastructure.sh
set -uo pipefail
K=/opt/kafka/bin
BOOT=localhost:19092
fail=0
ok()   { echo "PASS: $*"; }
bad()  { echo "FAIL: $*"; fail=1; }

docker compose --profile cluster up -d --wait || { bad "compose up"; exit 1; }
ok "compose up (all healthchecks reported healthy)"

for t in payment-events payment-events-retry-1s payment-events-retry-5s payment-events-retry-30s \
         payment-events-dlt payment-audit-events payment-notification-events; do
  docker exec kafka-1 $K/kafka-topics.sh --bootstrap-server $BOOT --describe --topic "$t" >/dev/null 2>&1 \
    && ok "topic $t exists" || bad "topic $t missing"
done

docker exec kafka-1 $K/kafka-topics.sh --bootstrap-server $BOOT --describe --topic payment-events \
  | grep -q "ReplicationFactor: 3" && ok "payment-events RF=3" || bad "payment-events RF is not 3"
docker exec kafka-1 $K/kafka-configs.sh --bootstrap-server $BOOT --entity-type topics \
  --entity-name payment-events --describe | grep -q "min.insync.replicas=2" \
  && ok "payment-events min.insync.replicas=2" || bad "min.insync.replicas is not 2"

send() { echo "probe-$(date +%s%N)" | docker exec -i kafka-1 $K/kafka-console-producer.sh \
  --bootstrap-server kafka-1:19092,kafka-2:19092,kafka-3:19092 --topic payment-events \
  --producer-property acks=all --producer-property delivery.timeout.ms=15000 \
  --producer-property request.timeout.ms=5000 >/dev/null 2>&1; }

send && ok "write with all brokers up" || bad "write with all brokers up"
docker stop kafka-3 >/dev/null
sleep 10
send && ok "write with one broker down (ISR=2 satisfied)" || bad "write failed with one broker down"
docker stop kafka-2 >/dev/null
sleep 10
send && bad "write succeeded with only one broker (min ISR 2 not enforced)" \
     || ok "write rejected with one broker left (min ISR 2 enforced)"
docker start kafka-2 kafka-3 >/dev/null
echo "waiting for brokers to rejoin..."
sleep 30
docker compose --profile cluster ps

docker exec postgres psql -U postgres -tAc "SELECT datname FROM pg_database WHERE datname LIKE '%\_db'" \
  | sort | tr '\n' ' ' | grep -q "consumer_db" && ok "service databases exist" || bad "service databases missing"
curl -fsS http://localhost:8081/config | grep -qi backward && ok "schema registry default compatibility BACKWARD" \
  || bad "schema registry compatibility check"
curl -fsS -o /dev/null http://localhost:8085 && ok "kafka-ui reachable" || bad "kafka-ui not reachable"

exit $fail
