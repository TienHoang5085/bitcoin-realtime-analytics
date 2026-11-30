#!/usr/bin/env bash
# Whole-system test helper. Run from the repo root in Git Bash (see tests/e2e/README.md).
#
#   tests/e2e/e2e.sh up                  build images, start the whole stack on e2e paths
#   tests/e2e/e2e.sh rule                create the test alert rule (webhook only)
#   tests/e2e/e2e.sh probe               every 30 s, record how fresh Gold is in MongoDB (Ctrl+C to stop)
#   tests/e2e/e2e.sh fault ingestion [s] kill the ingestion service, start it again after s seconds (300)
#   tests/e2e/e2e.sh fault kafka         restart the Kafka container (data is kept)
#   tests/e2e/e2e.sh fault spark         kill the Spark job, start it again after 60 s
#   tests/e2e/e2e.sh fault all           stop every container, start them again after 60 s
#   tests/e2e/e2e.sh finish              stop ingestion, let Spark drain, save every log, stop the apps
#   tests/e2e/e2e.sh measure             latency, completeness vs Binance, alerts, data reconciliation
#   tests/e2e/e2e.sh down                stop the remaining containers
#
# Writes only to s3a://crypto-lake/e2e/ and MongoDB database crypto_analytics_e2e.
set -euo pipefail
export MSYS_NO_PATHCONV=1

REPO=$(pwd -W 2>/dev/null || pwd)
HERE="$REPO/tests/e2e"
OUT="$HERE/out"
DB=crypto_analytics_e2e
MONGO_ADMIN="mongodb://root:changeme@localhost:27017/?authSource=admin"
SPARK_IMAGE=crypto-analytics/spark:latest
DC=(docker compose -f docker-compose.yml -f docker-compose.e2e.yml)
# The network name depends on the folder the repo was cloned into
PROJECT=$("${DC[@]}" config --format json | python -c "import json, sys; print(json.load(sys.stdin)['name'])")
NET="${PROJECT}_crypto-net"
APPS=(crypto-ingestion-service crypto-spark-unified crypto-alert-consumer crypto-alert-api
      crypto-notification-svc crypto-dashboard crypto-webhook-sink)
mkdir -p "$OUT"

say() { echo "$(date -u +%H:%M:%S) $*"; }
event() { echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) $*" | tee -a "$OUT/events.log"; }
wait_healthy() {
  local end=$((SECONDS + ${2:-180}))
  until [ "$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$1")" = healthy ]; do
    [ $SECONDS -lt $end ] || { say "$1 not healthy after ${2:-180}s"; return 1; }
    sleep 3
  done
}
check_e2e_env() {  # never let the Spark job write to the real tables
  if ! docker exec crypto-spark-unified printenv DELTA_BASE_PATH | grep -q "/e2e/"; then
    docker stop crypto-spark-unified >/dev/null
    say "ABORT: crypto-spark-unified was not on the e2e paths and has been stopped"; exit 1
  fi
}
alert_offsets() {
  docker exec crypto-kafka kafka-get-offsets --bootstrap-server kafka:29092 --topic alert-events 2>/dev/null \
    | awk -F: '{s += $3} END {print s + 0}'
}

case "${1:-}" in
up)
  docker info >/dev/null
  free_gb=$(powershell.exe -NoProfile -Command "[int]((Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory/1MB)" | tr -d '\r')
  [ "${free_gb:-0}" -ge 6 ] || say "WARNING: only ${free_gb} GB RAM free; the whole stack needs about 6-7 GB"
  "${DC[@]}" build ingestion-service alert-api notification-service alert-consumer dashboard webhook-sink
  # Never recreate kafka: it has no volume
  docker compose up -d --no-recreate kafka minio mongodb
  wait_healthy crypto-kafka; wait_healthy crypto-mongodb
  "${DC[@]}" up -d --no-deps kafka-init minio-init
  "${DC[@]}" up -d --no-deps spark-master
  wait_healthy crypto-spark-master
  "${DC[@]}" up -d --no-deps spark-worker
  "${DC[@]}" up -d --no-deps --force-recreate spark-unified-job
  check_e2e_env
  "${DC[@]}" up -d --no-deps --force-recreate alert-api notification-service alert-consumer dashboard webhook-sink
  [ "$(docker exec crypto-alert-api printenv MONGO_DB)" = "$DB" ] || { say "ABORT: alert-api is not on $DB"; exit 1; }
  "${DC[@]}" up -d --no-deps ingestion-service
  [ -f "$OUT/start_time.txt" ] || date -u +%Y-%m-%dT%H:%M:%SZ > "$OUT/start_time.txt"
  event "UP whole stack started (start time $(cat "$OUT/start_time.txt"))"
  say "Dashboard http://localhost:8501 | Spark master http://localhost:8082 | Alert API http://localhost:8000/docs"
  ;;
rule)
  body='{"symbol":"BTCUSDT","timeframe":"5m","conditions":[{"field":"close","operator":">","value":0}],
         "logic":"AND","action":"WATCH","notification_channels":["webhook"],"email_address":null,
         "webhook_url":"http://webhook-sink:9999/hook","cooldown_seconds":300}'
  curl -sf -X POST http://localhost:8000/api/v1/rules/ -H "Content-Type: application/json" \
    -H "X-User-Id: e2e-tester" -d "$body"; echo
  docker exec crypto-mongodb mongosh --quiet "$MONGO_ADMIN" --eval \
    "print('e2e rules:', db.getSiblingDB('$DB').alert_rules.countDocuments({user_id: 'e2e-tester'}))"
  alert_offsets > "$OUT/alert_offsets_start.txt"
  event "RULE always-true webhook rule on BTCUSDT 5m created"
  ;;
probe)
  [ -f "$OUT/probe.csv" ] || echo "probe_utc,latest_window_end,latest_aggregated_at,gold_docs" > "$OUT/probe.csv"
  say "probing every 30 s into $OUT/probe.csv (Ctrl+C to stop)"
  while true; do
    docker exec crypto-mongodb mongosh --quiet "$MONGO_ADMIN" --eval "
      const c = db.getSiblingDB('$DB').gold_ohlcv;
      const g = c.find({symbol: 'BTCUSDT', timeframe: '5m'}).sort({window_start: -1}).limit(1).toArray()[0];
      print([new Date().toISOString(), g ? g.window_end.toISOString() : '', g ? g.aggregated_at.toISOString() : '',
             c.estimatedDocumentCount()].join(','));" >> "$OUT/probe.csv" 2>/dev/null || echo "$(date -u +%FT%TZ),,," >> "$OUT/probe.csv"
    sleep 30
  done
  ;;
fault)
  case "${2:-}" in
  ingestion)
    event "F1 START kill ingestion-service"; docker kill crypto-ingestion-service >/dev/null
    sleep "${3:-300}"; docker start crypto-ingestion-service >/dev/null; event "F1 END ingestion-service started again" ;;
  kafka)
    event "F2 START restart kafka"; docker restart crypto-kafka >/dev/null
    wait_healthy crypto-kafka; event "F2 END kafka healthy" ;;
  spark)
    event "F3 START kill spark job"; docker kill crypto-spark-unified >/dev/null
    sleep 60; docker start crypto-spark-unified >/dev/null; check_e2e_env; event "F3 END spark job started again" ;;
  all)
    event "F4 START stop every container"
    docker stop "${APPS[@]}" crypto-spark-worker crypto-spark-master crypto-kafka crypto-minio crypto-mongodb >/dev/null
    sleep 60
    docker start crypto-kafka crypto-minio crypto-mongodb >/dev/null   # start, never recreate
    wait_healthy crypto-kafka; wait_healthy crypto-mongodb
    docker start crypto-spark-master >/dev/null; wait_healthy crypto-spark-master
    docker start crypto-spark-worker >/dev/null
    docker start crypto-spark-unified >/dev/null; check_e2e_env
    docker start crypto-alert-api crypto-notification-svc crypto-alert-consumer crypto-dashboard \
      crypto-webhook-sink crypto-ingestion-service >/dev/null
    event "F4 END every container started again" ;;
  *) echo "fault ingestion|kafka|spark|all"; exit 1 ;;
  esac
  ;;
finish)
  event "FINISH stop ingestion, let Spark drain"
  docker stop crypto-ingestion-service >/dev/null
  sleep 240
  [ -f "$OUT/end_time.txt" ] || date -u +%Y-%m-%dT%H:%M:%SZ > "$OUT/end_time.txt"
  alert_offsets > "$OUT/alert_offsets_end.txt"
  mkdir -p "$OUT/logs"
  for c in "${APPS[@]}" crypto-spark-master crypto-spark-worker crypto-kafka; do
    docker logs "$c" > "$OUT/logs/$c.log" 2>&1 || true
  done
  docker stop crypto-spark-unified crypto-alert-consumer crypto-alert-api crypto-notification-svc \
    crypto-dashboard crypto-webhook-sink crypto-spark-worker crypto-spark-master >/dev/null
  event "FINISH logs saved to $OUT/logs, apps stopped (Kafka, MinIO, MongoDB still up for measure)"
  ;;
measure)
  "${DC[@]}" run --rm --no-deps -e MONGO_URI=mongodb://root:changeme@mongodb:27017 -e MONGO_DB=$DB \
    webhook-sink python /e2e/measure.py | tee "$OUT/measure.txt"
  docker run --rm --network $NET --memory 1500m \
    -e S3_ENDPOINT=http://minio:9000 -e AWS_ACCESS_KEY_ID=admin -e AWS_SECRET_ACCESS_KEY=password \
    -e AWS_REGION=us-east-1 -e MONGO_URI=mongodb://root:changeme@mongodb:27017 -e MONGO_DB=$DB \
    -e DELTA_BASE_PATH=s3a://crypto-lake/e2e/lakehouse -e FT_PATH_MARKER=/e2e/ \
    -e PYTHONPATH=/opt/spark/work-dir -v "$REPO/spark:/opt/spark/work-dir/spark:ro" \
    -v "$HERE:/e2e:ro" -v "$REPO/tests/fault_tolerance:/ft:ro" -w /opt/spark/work-dir $SPARK_IMAGE \
    sh -c 'for s in /e2e/compare_binance.py /ft/verify.py; do
             /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 1g --conf spark.sql.shuffle.partitions=4 \
               --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
               --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog $s 2>&1 \
               | grep -E "^RESULT|^MISSING|Error|Traceback"; done' | tee -a "$OUT/measure.txt"
  python "$REPO/tests/fault_tolerance/report.py" "$OUT/logs/crypto-spark-unified.log" | tee "$OUT/spark-report.txt" | head -60
  ;;
down)
  docker stop "${APPS[@]}" crypto-spark-worker crypto-spark-master crypto-kafka crypto-minio crypto-mongodb >/dev/null 2>&1 || true
  say "all e2e containers stopped"
  ;;
*)
  sed -n '2,15p' "$0"; exit 1 ;;
esac
