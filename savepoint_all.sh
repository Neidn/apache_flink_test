#!/usr/bin/env bash
# ============================================================
# savepoint_all.sh
# 실행 중인 모든 Flink Job에 Savepoint를 일괄 생성합니다.
# 스키마 추가/변경/재시작 전에 반드시 실행하세요.
#
# 사용법:
#   bash savepoint_all.sh                    # 전체 Job Savepoint
#   bash savepoint_all.sh <JOB_ID>           # 특정 Job만
# ============================================================

JOBMANAGER_CONTAINER="cdc-jobmanager"
SAVEPOINT_DIR="/flink/checkpoints/savepoints"
TIMESTAMP=$(date +%Y%m%d_%H%M%S)

GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m'

log() { echo -e "$(date '+%H:%M:%S') $1"; }

# Savepoint 저장 디렉터리 생성
docker exec "$JOBMANAGER_CONTAINER" mkdir -p "$SAVEPOINT_DIR" 2>/dev/null

# ── 실행 중인 Job 목록 수집 ──────────────────────────────────
if [ -n "$1" ]; then
  JOB_IDS=("$1")
else
  mapfile -t JOB_IDS < <(
    docker exec "$JOBMANAGER_CONTAINER" ./bin/flink list 2>/dev/null \
      | grep -oP '(?<=: )[a-f0-9]{32}(?= :)' || true
  )
fi

if [ ${#JOB_IDS[@]} -eq 0 ]; then
  log "${YELLOW}실행 중인 Job이 없습니다.${NC}"
  exit 0
fi

log "${YELLOW}▶ Savepoint 일괄 생성 시작 (${#JOB_IDS[@]}개 Job)${NC}"
echo ""

SUCCESS=0
FAIL=0

for job_id in "${JOB_IDS[@]}"; do
  sp_path="${SAVEPOINT_DIR}/${TIMESTAMP}_${job_id:0:8}"
  log "Job ${job_id:0:8}... → $sp_path"

  output=$(docker exec "$JOBMANAGER_CONTAINER" \
    ./bin/flink savepoint "$job_id" "$sp_path" 2>&1)

  if echo "$output" | grep -q "Savepoint completed"; then
    log "  ${GREEN}✓ 완료${NC}"
    SUCCESS=$((SUCCESS + 1))
  else
    log "  ${RED}✗ 실패: $(echo "$output" | tail -1)${NC}"
    FAIL=$((FAIL + 1))
  fi
done

echo ""
log "════════════════════════════"
log "  성공: ${GREEN}${SUCCESS}개${NC}  실패: ${RED}${FAIL}개${NC}"
log "  저장 위치: $SAVEPOINT_DIR"
log "════════════════════════════"
