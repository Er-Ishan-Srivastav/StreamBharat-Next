#!/usr/bin/env bash
# Phase 2 live acceptance launcher for StreamBharat-Next.
#
# Deterministic sequence (handoff Phase 4 contract):
#   preflight -> start continuous serving (local[1]) -> start 21-query live
#   pipeline (standalone cluster, sized for the 2-core/2-GiB worker) ->
#   startup gate (status-file based, never driver liveness) -> chaos producer
#   run -> producer-first bounded drain -> single SIGTERM pipeline stop ->
#   snapshot -> resume from the SAME Delta/checkpoint root -> gate -> short
#   burst -> stop -> snapshot -> reconcile -> final serving pass -> verifier
#   (exit 0 only on a full pass) -> acceptance report.
#
# Run from the repository root on the host (Git Bash/UCRT64 or Linux):
#   bash scripts/run_phase2_acceptance.sh
#
# Key environment overrides:
#   COMPOSE_PROJECT   Compose project (default sbnext-accept-20261202)
#   RUN_ID            Acceptance run id (default phase2-<UTC stamp>-<pid>)
#   DELTA_ROOT        Run-scoped Delta root (default lake/live_demo/<RUN_ID>)
#   RATE              Producer events/second (default 5)
#   CHAOS_SECONDS     Producer duration (default 30)
#   DISRUPTION_RATE   Disruption profile rate (default 0.3)
#   SEED              Producer seed (default 41)
#   GATE_SECONDS      Initial startup gate budget (default 90, acceptance contract)
#   RESUME_GATE_SECONDS  Resume gate budget incl. checkpoint recovery (default 150)
#   STOP_TIMEOUT      Per-process stop budget in seconds (default 300)
#   RESUME            1 to run the resume stage (default 1)
#   BURST_RATE/BURST_SECONDS  Post-resume verification burst (2 x 15)
#   PHASE2_SOURCE_DIR Hybrid source dir with ads/ad_campaigns.csv (+ content/catalog_*.json)
#
# Evidence and failure handling:
#   * Every step logs under logs/phase2_acceptance/<stamp>/<RUN_ID>/.
#   * The error trap preserves logs/state, stops each process at most once
#     (shutdown-in-progress guard) and exits 1. No destructive Docker or Git
#     command is ever issued by this script.
set -euo pipefail

COMPOSE_PROJECT="${COMPOSE_PROJECT:-sbnext-accept-20261202}"
REBUILD_FILE="${REBUILD_FILE:-docker-compose.rebuild.yml}"
ACCEPTANCE_FILE="${ACCEPTANCE_FILE:-docker-compose.acceptance.yml}"
RUN_STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
RUN_ID="${RUN_ID:-phase2-${RUN_STAMP}-$$}"
DELTA_ROOT="${DELTA_ROOT:-lake/live_demo/${RUN_ID}}"
LOG_ROOT="${LOG_ROOT:-logs/phase2_acceptance/${RUN_STAMP}}"
LOG_DIR="${LOG_DIR:-${LOG_ROOT}/${RUN_ID}}"

RATE="${RATE:-5}"
CHAOS_SECONDS="${CHAOS_SECONDS:-30}"
DISRUPTION_RATE="${DISRUPTION_RATE:-0.3}"
SEED="${SEED:-41}"
GATE_SECONDS="${GATE_SECONDS:-90}"
RESUME_GATE_SECONDS="${RESUME_GATE_SECONDS:-150}"
STOP_TIMEOUT="${STOP_TIMEOUT:-300}"
RESUME="${RESUME:-1}"
BURST_RATE="${BURST_RATE:-2}"
BURST_SECONDS="${BURST_SECONDS:-15}"
SERVING_INTERVAL="${SERVING_INTERVAL:-60}"
TRIGGER_SECONDS="${TRIGGER_SECONDS:-10}"
START_STAGGER_SECONDS="${START_STAGGER_SECONDS:-1.0}"
DRAIN_SECONDS="${DRAIN_SECONDS:-30}"
EXPECTED_QUERIES="${EXPECTED_QUERIES:-21}"

STATUS_FILE_REL="${DELTA_ROOT}/pipeline_status.json"
SERVING_PIDFILE="${LOG_DIR}/serving.pid"
INITIAL_PIDFILE="${LOG_DIR}/pipeline-initial.pid"
RESUME_PIDFILE="${LOG_DIR}/pipeline-resume.pid"
KAFKA_INTERNAL_BOOTSTRAP="kafka:29092"

COMPOSE_BASE=(-p "$COMPOSE_PROJECT" -f "$REBUILD_FILE")
if [[ -f "$ACCEPTANCE_FILE" ]]; then
  COMPOSE_BASE+=(-f "$ACCEPTANCE_FILE")
fi

log() { printf '[%s] %s\n' "$(date -u +%H:%M:%SZ)" "$*"; }
fail() {
  log "ERROR: $*" >&2
  # Explicit exit does not fire the ERR trap, so run the same guarded
  # cleanup here. Guards make repeat invocation a no-op.
  stop_pipeline_once "${PIPELINE_STOP_PIDFILE:-$INITIAL_PIDFILE}" || true
  stop_serving_once || true
  exit 1
}

compose() { docker compose "${COMPOSE_BASE[@]}" "$@"; }

# ---------------------------------------------------------------------------
# process control helpers (each process is stopped at most once)
# ---------------------------------------------------------------------------
SERVING_STOPPED=0
PIPELINE_STOP_IN_PROGRESS=0
PIPELINE_STOPPED=0

process_alive() { # pidfile
  local pidfile="$1" pid
  [[ -f "$pidfile" ]] || return 1
  pid="$(cat "$pidfile" 2>/dev/null || true)"
  [[ "$pid" =~ ^[0-9]+$ ]] || return 1
  compose exec -T workspace kill -0 "$pid" 2>/dev/null
}

stop_process() { # pidfile label budget
  local pidfile="$1" label="$2" budget="$3" pid waited=0
  if ! process_alive "$pidfile"; then
    log "$label: not running; nothing to stop."
    return 0
  fi
  pid="$(cat "$pidfile")"
  log "$label: sending SIGTERM once to PID $pid (budget ${budget}s)."
  compose exec -T workspace kill -TERM "$pid" 2>/dev/null || true
  while (( waited < budget )); do
    if ! process_alive "$pidfile"; then
      log "$label: stopped after ${waited}s."
      return 0
    fi
    sleep 2
    waited=$((waited + 2))
  done
  log "WARN: $label still running after ${budget}s; escalating to SIGKILL." >&2
  compose exec -T workspace kill -KILL "$pid" 2>/dev/null || true
  sleep 2
}

stop_pipeline_once() { # pidfile
  if (( PIPELINE_STOPPED == 1 )); then
    log "pipeline stop requested again; already stopped (guard). Skipping."
    return 0
  fi
  if (( PIPELINE_STOP_IN_PROGRESS == 1 )); then
    log "pipeline stop already in progress (guard). Not invoking a second stop."
    return 0
  fi
  PIPELINE_STOP_IN_PROGRESS=1
  stop_process "$1" "pipeline" "$STOP_TIMEOUT" || true
  PIPELINE_STOPPED=1
  PIPELINE_STOP_IN_PROGRESS=0
}

stop_serving_once() {
  if (( SERVING_STOPPED == 1 )); then
    return 0
  fi
  stop_process "$SERVING_PIDFILE" "serving" 60 || true
  SERVING_STOPPED=1
}

on_error() {
  local exit_code=$?
  local line="${1:-?}"
  log "ERROR: acceptance step failed (exit=$exit_code line=$line). Preserving all evidence under $LOG_DIR." >&2
  # Producer-first contract: the producer is synchronous, so only pipeline
  # and serving need bounded termination here. Guards prevent double stops.
  # fail() performs the same guarded cleanup for explicit exits.
  stop_pipeline_once "${PIPELINE_STOP_PIDFILE:-$INITIAL_PIDFILE}" || true
  stop_serving_once || true
  {
    printf '{"ok": false, "run_id": "%s", "delta_root": "%s", "failed_at_line": %s, "exit_code": %s}\n' \
      "$RUN_ID" "$DELTA_ROOT" "$line" "$exit_code"
  } > "${LOG_DIR}/acceptance-report.json" 2>/dev/null || true
  exit 1
}
trap 'on_error $LINENO' ERR

# ---------------------------------------------------------------------------
# preflight
# ---------------------------------------------------------------------------
preflight() {
  command -v docker >/dev/null 2>&1 || fail "docker is required on the host."
  mkdir -p "$LOG_DIR" "$DELTA_ROOT"

  # Git metadata is optional (the workspace container has no git; the host may
  # run without git metadata too). Never fail acceptance on metadata.
  local git_sha="unknown" git_dirty="unknown"
  if command -v git >/dev/null 2>&1; then
    git_sha="$(git rev-parse --short HEAD 2>/dev/null || echo unknown)"
    if [[ -n "$(git status --porcelain 2>/dev/null | head -1)" ]]; then
      git_dirty="true"
    else
      git_dirty="false"
    fi
  fi
  {
    printf 'run_id=%s\n' "$RUN_ID"
    printf 'delta_root=%s\n' "$DELTA_ROOT"
    printf 'git_sha=%s\n' "$git_sha"
    printf 'git_dirty=%s\n' "$git_dirty"
    printf 'compose_project=%s\n' "$COMPOSE_PROJECT"
    printf 'compose_files=%s\n' "${COMPOSE_BASE[*]}"
  } > "${LOG_DIR}/run-metadata.txt"

  # 1) All Compose services exist and are running.
  local svc cid state
  for svc in kafka kafka-ui postgres metabase-db metabase spark-master spark-worker workspace; do
    cid="$(compose ps -q "$svc" 2>/dev/null || true)"
    [[ -n "$cid" ]] || fail "service '$svc' has no container; start the acceptance stack first (see docs/demo-runbook.md)."
    state="$(docker inspect -f '{{.State.Status}}' "$cid" 2>/dev/null || echo missing)"
    [[ "$state" == "running" ]] || fail "service '$svc' is '$state', expected running."
  done
  compose ps > "${LOG_DIR}/compose-ps.txt" 2>&1 || true
  log "preflight: all 8 Compose services running."

  # 1b) Optional image rebuild. A stale streambharat-spark:3.5.3 image is the
  # root cause of "Missing workspace dependencies" failures: the current
  # Dockerfile.spark installs pyspark/delta/confluent-kafka/psycopg2/pytest via
  # pip extras. Rebuilding and recreating containers preserves every named
  # volume (no data, checkpoints or logs are touched).
  if [[ "${PHASE2_REBUILD:-0}" == "1" ]]; then
    log "PHASE2_REBUILD=1: rebuilding stack image and recreating containers (volumes preserved)."
    compose build > "${LOG_DIR}/compose-build.log" 2>&1 \
      || { tail -30 "${LOG_DIR}/compose-build.log" >&2; fail "image build failed; see ${LOG_DIR}/compose-build.log"; }
    compose up -d --force-recreate > "${LOG_DIR}/compose-recreate.log" 2>&1 \
      || { tail -30 "${LOG_DIR}/compose-recreate.log" >&2; fail "container recreation failed; see ${LOG_DIR}/compose-recreate.log"; }
    log "rebuild complete."
  fi

  # 1c) Workspace Python dependencies must be importable inside the container.
  local dep_output
  if ! dep_output="$(compose exec -T workspace python3 -c \
      'import pyspark, delta, confluent_kafka, psycopg2; print("ok")' 2>&1)"; then
    fail "workspace dependencies missing (${dep_output}). Fix with: PHASE2_REBUILD=1 bash scripts/run_phase2_acceptance.sh
  or manually: docker compose -p ${COMPOSE_PROJECT} -f ${REBUILD_FILE} -f ${ACCEPTANCE_FILE} build &&
  docker compose -p ${COMPOSE_PROJECT} -f ${REBUILD_FILE} -f ${ACCEPTANCE_FILE} up -d --force-recreate"
  fi
  log "preflight: workspace dependencies importable (pyspark, delta, confluent_kafka, psycopg2)."

  # 2) Kafka broker reachable; canonical topics exist (idempotent create).
  local kafka_cid
  kafka_cid="$(compose ps -q kafka)"
  local attempt
  for attempt in $(seq 1 30); do
    if docker exec "$kafka_cid" /opt/kafka/bin/kafka-broker-api-versions.sh \
        --bootstrap-server localhost:29092 >/dev/null 2>&1; then
      break
    fi
    (( attempt == 30 )) && fail "Kafka broker did not become ready."
    sleep 2
  done
  local topic_spec topic partitions
  for topic_spec in \
    "ott.player.events:6" "ott.billing.subscr:3" "ott.billing.settle:3" \
    "ott.app.search:3" "ott.app.ratings:1" "ott.ads.breaks:3" "ott.ads.impressions:3" \
    "ott.live.plays:6" "ott.live.ads:6" "ott.dlq:1" "ott.metrics.trending:1" \
    "ott.alerts.ad_pacing:1" "ott.ref.subscription_state:3"; do
    topic="${topic_spec%%:*}"; partitions="${topic_spec##*:}"
    docker exec "$kafka_cid" /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server localhost:29092 --create --if-not-exists \
      --topic "$topic" --partitions "$partitions" --replication-factor 1 \
      >> "${LOG_DIR}/kafka-topics.log" 2>&1
  done
  log "preflight: Kafka reachable; 13 topics ensured."

  # 3) Spark master/worker registration and advertised capacity (evidence).
  local master_cid worker_cid master_html workers_alive
  master_cid="$(compose ps -q spark-master)"
  worker_cid="$(compose ps -q spark-worker)"
  docker exec "$master_cid" python3 -c \
    "import urllib.request;print(urllib.request.urlopen('http://localhost:8080',timeout=10).read().decode())" \
    > "${LOG_DIR}/spark-master-ui.html" 2>&1 || true
  docker exec "$worker_cid" python3 -c \
    "import urllib.request;print(urllib.request.urlopen('http://localhost:8081',timeout=10).read().decode())" \
    > "${LOG_DIR}/spark-worker-ui.html" 2>&1 || true
  workers_alive="$(grep -o 'ALIVE' "${LOG_DIR}/spark-master-ui.html" 2>/dev/null | wc -l | tr -d ' ')"
  [[ "${workers_alive:-0}" -ge 1 ]] \
    || fail "no ALIVE Spark worker registered on the master (see ${LOG_DIR}/spark-master-ui.html)."
  if grep -q 'Cores' "${LOG_DIR}/spark-master-ui.html" 2>/dev/null; then
    grep -o 'Cores[^<]*' "${LOG_DIR}/spark-master-ui.html" | head -3 \
      > "${LOG_DIR}/worker-capacity.txt" 2>/dev/null || true
  fi
  local running_apps
  running_apps="$(grep -o 'RUNNING' "${LOG_DIR}/spark-master-ui.html" 2>/dev/null | wc -l | tr -d ' ')"
  if [[ "${running_apps:-0}" -gt 0 ]]; then
    log "WARN: ${running_apps} RUNNING Spark application(s) visible on the master before start; inspect ${LOG_DIR}/spark-master-ui.html."
  fi
  log "preflight: ${workers_alive} ALIVE worker(s); capacity evidence saved."

  # 4) Source references for Q9/Q17 enrichment and Q18 pacing.
  local source_dir="${PHASE2_SOURCE_DIR:-}"
  if [[ -z "$source_dir" ]]; then
    local candidate
    for candidate in $(ls -dt data/hybrid/*/source data/hybrid/raw 2>/dev/null || true); do
      if [[ -f "$candidate/ads/ad_campaigns.csv" ]]; then
        source_dir="$candidate"
        break
      fi
    done
  fi
  [[ -n "$source_dir" ]] || fail "no hybrid source dir found; set PHASE2_SOURCE_DIR (needs ads/ad_campaigns.csv)."
  CAMPAIGNS_PATH="${PHASE2_CAMPAIGNS:-${source_dir}/ads/ad_campaigns.csv}"
  [[ -f "$CAMPAIGNS_PATH" ]] || fail "campaigns file not found: $CAMPAIGNS_PATH"
  CATALOG_PATH="${PHASE2_CATALOG:-$(ls -1t ${source_dir}/content/catalog_*.json 2>/dev/null | head -1 || true)}"
  if [[ -z "$CATALOG_PATH" || ! -f "$CATALOG_PATH" ]]; then
    CATALOG_PATH=""
    log "WARN: no catalogue snapshot under ${source_dir}/content; Q17 baseline and session enrichment will run degraded."
  fi
  SOURCE_DIR_USED="$source_dir"
  log "preflight: source=$source_dir campaigns=$CAMPAIGNS_PATH catalog=${CATALOG_PATH:-<none>}"
}

# ---------------------------------------------------------------------------
# stage helpers (all Python steps execute inside the workspace container)
# ---------------------------------------------------------------------------
start_serving() {
  log "starting continuous PostgreSQL serving (SPARK_MASTER=local[1], delta-root=$DELTA_ROOT)"
  compose exec \
    -e SPARK_MASTER=local[1] \
    -e SERVING_DELTA_ROOT="$DELTA_ROOT" \
    -e SB_PIDFILE="$SERVING_PIDFILE" \
    -e SB_LOG="${LOG_DIR}/serving.log" \
    -e SB_INTERVAL="$SERVING_INTERVAL" \
    -d workspace bash -lc '
      echo $$ > "$SB_PIDFILE"
      exec python3 -m streambharat.serve_postgres --continuous \
        --interval-seconds "$SB_INTERVAL" \
        --delta-root "$SERVING_DELTA_ROOT" >> "$SB_LOG" 2>&1
    '
  local waited=0
  while (( waited < 180 )); do
    if grep -q "Serving pass" "${LOG_DIR}/serving.log" 2>/dev/null; then
      log "serving: first pass completed after ${waited}s."
      return 0
    fi
    if ! process_alive "$SERVING_PIDFILE"; then
      tail -40 "${LOG_DIR}/serving.log" >&2 || true
      fail "serving process exited before the first pass (see ${LOG_DIR}/serving.log)."
    fi
    sleep 3
    waited=$((waited + 3))
  done
  tail -40 "${LOG_DIR}/serving.log" >&2 || true
  fail "serving did not complete a first pass within 180s."
}

start_pipeline() { # logfile pidfile
  local logfile="$1" pidfile="$2"
  log "starting 21-query live pipeline (log=$logfile)"
  compose exec \
    -e SPARK_EXECUTOR_CORES=2 \
    -e SPARK_CORES_MAX=2 \
    -e SPARK_EXECUTOR_MEMORY=1500m \
    -e SPARK_SHUFFLE_PARTITIONS=2 \
    -e SB_DELTA_ROOT="$DELTA_ROOT" \
    -e SB_STATUS_FILE="$STATUS_FILE_REL" \
    -e SB_RUN_ID="$RUN_ID" \
    -e SB_CATALOG="$CATALOG_PATH" \
    -e SB_CAMPAIGNS="$CAMPAIGNS_PATH" \
    -e SB_LOG="$logfile" \
    -e SB_PIDFILE="$pidfile" \
    -e SB_TRIGGER="$TRIGGER_SECONDS" \
    -e SB_STAGGER="$START_STAGGER_SECONDS" \
    -e SB_DRAIN="$DRAIN_SECONDS" \
    -d workspace bash -lc '
      echo $$ > "$SB_PIDFILE"
      exec python3 -m streambharat.live_pipeline \
        --delta-root "$SB_DELTA_ROOT" \
        --status-file "$SB_STATUS_FILE" \
        --run-id "$SB_RUN_ID" \
        --campaigns "$SB_CAMPAIGNS" \
        --trigger-seconds "$SB_TRIGGER" \
        --start-stagger-seconds "$SB_STAGGER" \
        --drain-seconds "$SB_DRAIN" \
        ${SB_CATALOG:+--catalog "$SB_CATALOG"} \
        >> "$SB_LOG" 2>&1
    '
}

run_gate() { # timeout output-json
  compose exec -T workspace python3 scripts/phase2_tools.py gate \
    --status-file "$STATUS_FILE_REL" \
    --expected-queries "$EXPECTED_QUERIES" \
    --timeout "$1" \
    --poll-seconds 3 \
    --output "$2"
}

run_producer() { # report-json rate seconds
  compose exec -T workspace python3 producers/live_seven_feed.py \
    --profile disruption \
    --events-per-second "$2" \
    --seconds "$3" \
    --disruption-rate "$DISRUPTION_RATE" \
    --seed "$SEED" \
    --bootstrap-servers "$KAFKA_INTERNAL_BOOTSTRAP" \
    > "$1" 2> "${1%.json}.stderr.log"
  compose exec -T workspace python3 scripts/phase2_tools.py producer-check --report "$1"
}

run_snapshot() { # output-json
  compose exec -T workspace python3 scripts/phase2_tools.py snapshot \
    --delta-root "$DELTA_ROOT" > "$1"
}

# ---------------------------------------------------------------------------
# main sequence
# ---------------------------------------------------------------------------
main() {
  preflight

  PIPELINE_STOP_PIDFILE="$INITIAL_PIDFILE"
  start_serving
  start_pipeline "${LOG_DIR}/pipeline-initial.log" "$INITIAL_PIDFILE"

  log "startup gate: waiting for $EXPECTED_QUERIES healthy queries (budget ${GATE_SECONDS}s)."
  run_gate "$GATE_SECONDS" "${LOG_DIR}/gate-initial.json" \
    || { compose exec -T workspace cat "$STATUS_FILE_REL" > "${LOG_DIR}/status-gate-failure.json" 2>/dev/null || true; \
         tail -80 "${LOG_DIR}/pipeline-initial.log" >&2 || true; \
         fail "startup gate did not pass; evidence preserved under $LOG_DIR."; }
  log "startup gate passed: $(grep -o '\"healthy\": [0-9]*' "${LOG_DIR}/gate-initial.json" | head -1)"
  cp "$DELTA_ROOT/pipeline_status.json" "${LOG_DIR}/status-after-initial.json" 2>/dev/null || true

  log "chaos producer: ${RATE} events/s for ${CHAOS_SECONDS}s at disruption rate ${DISRUPTION_RATE}."
  run_producer "${LOG_DIR}/producer-initial.json" "$RATE" "$CHAOS_SECONDS"

  # Producer-first shutdown: the producer has already exited synchronously.
  log "bounded processing drain (${DRAIN_SECONDS}s inside the pipeline stop sequence)."
  PIPELINE_STOP_PIDFILE="$INITIAL_PIDFILE"
  stop_pipeline_once "$INITIAL_PIDFILE"

  if [[ "$RESUME" == "1" ]]; then
    log "resume stage: snapshotting pre-resume Delta commits."
    run_snapshot "${LOG_DIR}/snapshot-before.json"
    log "resume stage: restarting pipeline from the same Delta/checkpoint root."
    start_pipeline "${LOG_DIR}/pipeline-resume.log" "$RESUME_PIDFILE"
    PIPELINE_STOP_PIDFILE="$RESUME_PIDFILE"
    run_gate "$RESUME_GATE_SECONDS" "${LOG_DIR}/gate-resume.json" \
      || { compose exec -T workspace cat "$STATUS_FILE_REL" > "${LOG_DIR}/status-resume-gate-failure.json" 2>/dev/null || true; \
           tail -80 "${LOG_DIR}/pipeline-resume.log" >&2 || true; \
           fail "resume startup gate did not pass; evidence preserved under $LOG_DIR."; }
    log "post-resume burst: ${BURST_RATE} events/s for ${BURST_SECONDS}s."
    run_producer "${LOG_DIR}/producer-resume-burst.json" "$BURST_RATE" "$BURST_SECONDS" || true
    stop_pipeline_once "$RESUME_PIDFILE"
    run_snapshot "${LOG_DIR}/snapshot-after.json"
  else
    log "resume stage skipped (RESUME=$RESUME)."
  fi

  # Reconciliation is best-effort: PySpark runs inside the workspace.
  local total_published=0 rc=0
  for report in "${LOG_DIR}"/producer-*.json; do
    [[ -f "$report" ]] || continue
    local n
    n="$(python3 -c "import json,sys;print(json.load(open(sys.argv[1])).get('published_events',0))" "$report" 2>/dev/null || echo 0)"
    total_published=$((total_published + n))
  done
  log "reconciliation: expecting ${total_published} published events in Bronze."
  compose exec -T workspace python3 scripts/phase2_tools.py reconcile \
    --delta-root "$DELTA_ROOT" --expected-events "$total_published" \
    > "${LOG_DIR}/reconciliation.json" 2>"${LOG_DIR}/reconciliation.stderr.log" || rc=$?
  if (( rc == 3 )); then
    log "WARN: reconciliation skipped (no usable PySpark runtime): $(head -c 200 "${LOG_DIR}/reconciliation.json" 2>/dev/null || true)"
  elif (( rc != 0 )); then
    log "WARN: reconciliation reported a mismatch (rc=$rc); the verifier will judge."
  fi

  log "stopping continuous serving before the final reconciliation pass."
  stop_serving_once
  log "final one-shot serving pass over the run root."
  compose exec -T workspace python3 -m streambharat.serve_postgres \
    --delta-root "$DELTA_ROOT" > "${LOG_DIR}/serving-final.log" 2>&1 || true

  log "running Phase 2 acceptance verifier."
  local reports="${LOG_DIR}/producer-initial.json"
  [[ -f "${LOG_DIR}/producer-resume-burst.json" ]] && reports="${reports},${LOG_DIR}/producer-resume-burst.json"
  local verify_args=(
    --delta-root "$DELTA_ROOT"
    --status-file "$STATUS_FILE_REL"
    --producer-reports "$reports"
    --live-gate "${LOG_DIR}/gate-initial.json"
    --expect-disruption
    --output "${LOG_DIR}/verifier-report.json"
  )
  if [[ "$RESUME" == "1" ]]; then
    verify_args+=(--resume
      --snapshot-before "${LOG_DIR}/snapshot-before.json"
      --snapshot-after "${LOG_DIR}/snapshot-after.json")
    [[ -f "${LOG_DIR}/producer-resume-burst.json" ]] && verify_args+=(--burst-report "${LOG_DIR}/producer-resume-burst.json")
  fi
  [[ -f "${LOG_DIR}/reconciliation.json" ]] && verify_args+=(--reconciliation "${LOG_DIR}/reconciliation.json")
  local verify_rc=0
  compose exec -T workspace python3 scripts/verify_phase2_acceptance.py "${verify_args[@]}" \
    || verify_rc=$?

  {
    printf '{\n'
    printf '  "ok": %s,\n' "$([[ $verify_rc -eq 0 ]] && echo true || echo false)"
    printf '  "run_id": "%s",\n' "$RUN_ID"
    printf '  "delta_root": "%s",\n' "$DELTA_ROOT"
    printf '  "log_dir": "%s",\n' "$LOG_DIR"
    printf '  "total_published_events": %s,\n' "$total_published"
    printf '  "verifier_exit_code": %s,\n' "$verify_rc"
    printf '  "verifier_report": "%s",\n' "${LOG_DIR}/verifier-report.json"
    printf '  "completed_at": "%s"\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    printf '}\n'
  } > "${LOG_DIR}/acceptance-report.json"

  if (( verify_rc == 0 )); then
    log "PHASE 2 ACCEPTANCE PASSED. Report: ${LOG_DIR}/acceptance-report.json"
    exit 0
  fi
  log "PHASE 2 ACCEPTANCE FAILED (verifier exit $verify_rc). Evidence: ${LOG_DIR}" >&2
  exit 1
}

main "$@"