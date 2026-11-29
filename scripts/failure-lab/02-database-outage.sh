#!/usr/bin/env bash
# Scenario 2: stop PostgreSQL while the consumer is running. Expect: no retry-topic churn, no DLT, lag grows,
# offsets stay uncommitted, and full recovery after PostgreSQL returns.
# Prerequisites: compose stack up (cluster or dev), consumer service on :8082, JWT_PUBLIC_KEY_PATH exported.
set -uo pipefail
cd "$(dirname "$0")/../.."
TOKEN=$(python3 scripts/dev-token.py VIEWER)
K=/opt/kafka/bin
BROKER=${KAFKA_CONTAINER:-kafka-1}
BOOT=${KAFKA_INTERNAL_BOOTSTRAP:-kafka-1:19092}
N=${EVENTS:-200}

lag() {
  curl -fsS -H "Authorization: Bearer $TOKEN" localhost:8082/api/v1/consumer/lag |
    python3 -c "import sys,json; print(sum(p['lag'] for p in json.load(sys.stdin) if p['topic']=='payment-events'))"
}
metric() { curl -fsS localhost:8082/actuator/prometheus | awk -v m="$1" '$1==m {print $2}' | head -1; }
ledger_rows() { docker exec postgres psql -U postgres -d consumer_db -tAc "SELECT count(*) FROM payment_ledger"; }

before=$(ledger_rows)
echo "ledger rows before: $before"
echo "1/5 stopping PostgreSQL"; docker stop postgres >/dev/null

echo "2/5 publishing $N events straight to Kafka (bypasses the producer service, which needs the DB)"
python3 - "$N" <<'PY' | docker exec -i "$BROKER" $K/kafka-console-producer.sh --bootstrap-server "$BOOT" \
    --topic payment-events --property parse.key=true --property key.separator='|' >/dev/null
import sys, uuid, json, datetime
n = int(sys.argv[1])
now = datetime.datetime.now(datetime.timezone.utc).isoformat().replace("+00:00", "Z")
for i in range(n):
    payer, payee = f"LAB-{i % 20:03d}", f"LAB-{(i + 1) % 20:03d}"
    ev = {"eventId": str(uuid.uuid4()), "paymentId": str(uuid.uuid4()), "payerAccountId": payer,
          "payeeAccountId": payee, "amount": 1.00, "currency": "USD", "createdAt": now, "schemaVersion": 1}
    print(f"{payer}|{json.dumps(ev)}")
PY
sleep 25
l1=$(lag); sleep 10; l2=$(lag)
echo "3/5 lag while DB is down: $l1 then $l2 (expected: > 0 and not shrinking)"
echo "    infra backoffs so far: $(metric kafkashield_consumer_infra_unavailable_total)"
echo "    retry/DLT counters must stay 0: retry=$(metric kafkashield_consumer_retry_total) dlt=$(metric kafkashield_consumer_dlt_total)"

echo "4/5 starting PostgreSQL"; docker start postgres >/dev/null
for i in $(seq 1 60); do
  [ "$(docker inspect -f '{{.State.Health.Status}}' postgres 2>/dev/null)" = healthy ] && break; sleep 2
done
for i in $(seq 1 60); do
  [ "$(lag)" = "0" ] && break; sleep 3
done
after=$(ledger_rows)
echo "5/5 lag now: $(lag); ledger rows: $before -> $after (expected +$((N * 2)))"
fail=0
[ "$l2" -gt 0 ] || { echo "FAIL: lag did not grow during outage"; fail=1; }
[ "$(lag)" = "0" ] || { echo "FAIL: lag did not drain after recovery"; fail=1; }
[ $((after - before)) -eq $((N * 2)) ] || { echo "FAIL: ledger delta is not exactly 2 x events (loss or duplicate)"; fail=1; }
[ $fail -eq 0 ] && echo "PASS" || echo "FAILED"
exit $fail
