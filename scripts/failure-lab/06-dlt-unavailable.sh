#!/usr/bin/env bash
# Scenario 6: the DLT cannot accept writes. Expect: the poison record is NOT acknowledged (lag stays > 0), nothing
# reaches the DLT, and after the DLT recovers the record lands there exactly once.
# Trick: raise min.insync.replicas of ONLY the DLT topic to 3 and stop one broker, so DLT writes fail while
# payment-events (min ISR 2) keeps working.
set -uo pipefail
cd "$(dirname "$0")/../.."
TOKEN=$(python3 scripts/dev-token.py VIEWER)
K=/opt/kafka/bin
BOOT=kafka-1:19092,kafka-2:19092
dlt_count() { docker exec kafka-1 $K/kafka-run-class.sh kafka.tools.GetOffsetShell --bootstrap-server $BOOT --topic payment-events-dlt --time -1 |
  awk -F: '{s+=$3} END {print s+0}'; }
lag() { curl -fsS -H "Authorization: Bearer $TOKEN" localhost:8082/api/v1/consumer/lag |
  python3 -c "import sys,json; print(sum(p['lag'] for p in json.load(sys.stdin) if p['topic']=='payment-events'))"; }

base=$(dlt_count)
docker exec kafka-1 $K/kafka-configs.sh --bootstrap-server $BOOT --alter --entity-type topics \
  --entity-name payment-events-dlt --add-config min.insync.replicas=3 >/dev/null
docker stop kafka-3 >/dev/null; sleep 10
echo "poison message -> payment-events"
echo "POISON|{this is not json" | docker exec -i kafka-1 $K/kafka-console-producer.sh --bootstrap-server $BOOT \
  --topic payment-events --property parse.key=true --property key.separator='|' >/dev/null
sleep 30
echo "DLT records added while DLT is unavailable: $(( $(dlt_count) - base )) (expected 0)"
echo "consumer lag (record must still be unacknowledged): $(lag) (expected >= 1)"
fail=0
[ $(( $(dlt_count) - base )) -eq 0 ] || fail=1
[ "$(lag)" -ge 1 ] || fail=1

docker start kafka-3 >/dev/null
docker exec kafka-1 $K/kafka-configs.sh --bootstrap-server $BOOT --alter --entity-type topics \
  --entity-name payment-events-dlt --add-config min.insync.replicas=2 >/dev/null
for i in $(seq 1 40); do [ "$(lag)" = "0" ] && break; sleep 3; done
added=$(( $(dlt_count) - base ))
echo "after recovery: DLT records added = $added (expected exactly 1), lag = $(lag)"
[ "$added" -eq 1 ] || fail=1
[ $fail -eq 0 ] && echo "PASS" || echo "FAILED"
exit $fail
