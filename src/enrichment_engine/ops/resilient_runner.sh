#!/usr/bin/env bash
# Fault-tolerant concurrent enrichment runner with:
#   - Periodic network probing & suspect-row quarantine on transient outages
#   - Graceful worker refresh every REFRESH_SECONDS to prevent process aging
#   - Disk & available RAM watchdogs before resource exhaustion
set -euo pipefail

JOB_NAME="${1:?Usage: $0 JOB_NAME SAMPLE_CSV DB_PATH CACHE_DIR [WORKERS] [REFRESH_SECONDS] [RUNNER_CMD]}"
SAMPLE_CSV="${2:?}"
DB_PATH="${3:?}"
CACHE_DIR="${4:?}"
WORKERS="${5:-16}"
REFRESH_SECONDS="${6:-1800}"
RUNNER_CMD="${7:-python3 -m enrichment_engine}"
OUTAGE_MAX_PROBES="${OUTAGE_MAX_PROBES:-18}"

mkdir -p logs
LOG="logs/${JOB_NAME}.log"
echo $$ > "logs/${JOB_NAME}.pid"

log() {
  echo "$(date -Is) $*" >> "$LOG"
}

total_rows=$(python3 -c "import csv,sys; print(sum(1 for _ in csv.reader(open(sys.argv[1], newline=''))) - 1)" "$SAMPLE_CSV")
sq() {
  sqlite3 -cmd ".timeout 30000" "$DB_PATH" "$1"
}
remaining_rows() {
  local done_count
  done_count=$(sq "SELECT count(*) FROM stage_log WHERE stage='site'" 2>/dev/null || echo 0)
  echo $(( total_rows - done_count ))
}
network_up() {
  curl -s -m 8 -o /dev/null https://example.com || curl -s -m 8 -o /dev/null https://www.iana.org
}
network_healthy() {
  local ok=0
  for url in https://example.com https://www.iana.org https://www.rfc-editor.org https://www.w3.org; do
    curl -s -m 8 -o /dev/null "$url" && ok=$((ok + 1))
  done
  [ "$ok" -ge 3 ]
}
quarantine_suspects() {
  local mark_rowid=$1
  sq "
    CREATE TABLE IF NOT EXISTS network_suspects AS SELECT * FROM stage_log WHERE 0;
    INSERT INTO network_suspects
      SELECT * FROM stage_log WHERE stage='site' AND outcome IN ('no_site','error') AND rowid > ${mark_rowid};
    DELETE FROM stage_log
      WHERE stage='site' AND outcome IN ('no_site','error') AND rowid > ${mark_rowid};
  "
  log "Network recovery: quarantined no_site/error rows after rowid=${mark_rowid} and re-queued"
}

crashes=0
while [ "$(remaining_rows)" -gt 0 ]; do
  log "Starting worker: remaining=$(remaining_rows) workers=${WORKERS}"
  $RUNNER_CMD --sample "$SAMPLE_CSV" --db "$DB_PATH" --cache "$CACHE_DIR" --workers "$WORKERS" >> "logs/${JOB_NAME}_run.log" 2>&1 &
  RUN_PID=$!
  t0=$(date +%s)
  refreshed=0
  outage_probes=0
  mark_rowid=0
  long_outage=0

  while kill -0 "$RUN_PID" 2>/dev/null; do
    free_gb=$(df --output=avail -BG . | tail -1 | tr -dc '0-9')
    free_ram_mb=$(awk '/MemAvailable/{print int($2/1024)}' /proc/meminfo)
    if [ "$free_gb" -lt 3 ]; then
      log "WATCHDOG: low disk (${free_gb} GB < 3 GB), stopping gracefully"
      kill -TERM "$RUN_PID"; wait "$RUN_PID" || true; exit 2
    fi
    if [ "$free_ram_mb" -lt 700 ]; then
      log "WATCHDOG: low RAM (${free_ram_mb} MB < 700 MB), stopping gracefully"
      kill -TERM "$RUN_PID"; wait "$RUN_PID" || true; exit 3
    fi

    if network_up; then
      if [ "$outage_probes" -gt 0 ]; then
        log "Network restored after ${outage_probes} failed probes"
        quarantine_suspects "$mark_rowid"
        outage_probes=0
      fi
    else
      if [ "$outage_probes" -eq 0 ]; then
        mark_rowid=$(( $(sq "SELECT coalesce(max(rowid),0) FROM stage_log") - 60 ))
        [ "$mark_rowid" -lt 0 ] && mark_rowid=0
        log "Network outage detected; watermark rowid=${mark_rowid}"
      fi
      outage_probes=$((outage_probes + 1))
      if [ "$outage_probes" -ge "$OUTAGE_MAX_PROBES" ]; then
        log "WATCHDOG: prolonged outage (${outage_probes} probes), pausing worker"
        long_outage=1
        kill -TERM "$RUN_PID"
        break
      fi
    fi

    if [ "$outage_probes" -eq 0 ] && [ $(( $(date +%s) - t0 )) -ge "$REFRESH_SECONDS" ]; then
      log "REFRESH: ${REFRESH_SECONDS}s elapsed, restarting worker gracefully"
      refreshed=1
      kill -TERM "$RUN_PID"
      break
    fi
    sleep 15
  done

  wait "$RUN_PID" || exit_code=$?
  exit_code=${exit_code:-0}

  if [ "$long_outage" -eq 1 ]; then
    healthy_streak=0
    while [ "$healthy_streak" -lt 3 ]; do
      if network_healthy; then healthy_streak=$((healthy_streak + 1)); else healthy_streak=0; fi
      sleep 30
    done
    quarantine_suspects "$mark_rowid"
    log "Network stable, resuming"
    continue
  fi

  [ "$outage_probes" -gt 0 ] && quarantine_suspects "$mark_rowid"
  [ "$(remaining_rows)" -le 0 ] && break
  [ "$refreshed" -eq 1 ] && { sleep 5; continue; }

  crashes=$((crashes + 1))
  log "Worker exited unexpectedly (code=${exit_code}), consecutive crashes=${crashes}"
  [ "$crashes" -ge 5 ] && { log "Aborting after 5 consecutive crashes"; exit 4; }
  sleep 30
done
log "COMPLETED"
