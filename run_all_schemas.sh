#!/usr/bin/env bash
# ============================================================
# run_all_schemas.sh
# 스키마별 SQL 파일을 순차적으로 Flink Job으로 제출합니다.
#
# 사용법:
#   bash run_all_schemas.sh                  # sql/ 디렉터리 내 전체 실행
#   bash run_all_schemas.sh schema_a schema_b  # 특정 스키마만 실행
# ============================================================

SQL_DIR="/opt/flink/sql"
JOBMANAGER_CONTAINER="cdc-jobmanager"
LOG_FILE="/tmp/flink_submit_$(date +%Y%m%d_%H%M%S).log"

GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m'

log() { echo -e "$(date '+%H:%M:%S') $1" | tee -a "$LOG_FILE"; }

# ── 실행할 스키마 목록 결정 ──────────────────────────────────
if [ $# -gt 0 ]; then
  # 인자로 받은 스키마만 실행
  SCHEMAS=("$@")
  SQL_FILES=()
  for schema in "${SCHEMAS[@]}"; do
    f="$SQL_DIR/cdc_${schema}.sql"
    SQL_FILES+=("$f")
  done
else
  # sql/ 디렉터리에서 cdc_*.sql 파일 전체 수집 (템플릿 제외)
  mapfile -t SQL_FILES < <(
    docker exec "$JOBMANAGER_CONTAINER" \
      find "$SQL_DIR" -name 'cdc_*.sql' ! -name '*template*' | sort
  )
fi

if [ ${#SQL_FILES[@]} -eq 0 ]; then
  log "${RED}✗ 실행할 SQL 파일이 없습니다. flink/sql/cdc_*.sql 파일을 확인하세요.${NC}"
  exit 1
fi

log "${YELLOW}▶ Flink CDC 멀티 스키마 Job 제출 시작${NC}"
log "  대상 파일 수: ${#SQL_FILES[@]}"
log "  로그: $LOG_FILE"
echo ""

SUCCESS=0
FAIL=0
FAIL_LIST=()

# ── 파일별 순차 제출 ─────────────────────────────────────────
for sql_file in "${SQL_FILES[@]}"; do
  schema=$(basename "$sql_file" .sql | sed 's/^cdc_//')
  log "${YELLOW}[ $schema ]${NC} 제출 중..."

  # Job 중복 실행 방지: 같은 이름의 Job이 RUNNING 상태인지 확인
  running=$(docker exec "$JOBMANAGER_CONTAINER" \
    ./bin/flink list 2>/dev/null | grep -c "$schema" || true)

  if [ "$running" -gt 0 ]; then
    log "  ${YELLOW}⚠ 이미 실행 중인 Job 감지 — 건너뜁니다${NC}"
    continue
  fi

  # SQL 파일 실행
  output=$(docker exec "$JOBMANAGER_CONTAINER" \
    ./bin/sql-client.sh -f "$sql_file" 2>&1)

  if echo "$output" | grep -qiE 'error|exception|failed'; then
    log "  ${RED}✗ 실패${NC}"
    log "  $(echo "$output" | grep -iE 'error|exception|failed' | head -3)"
    FAIL=$((FAIL + 1))
    FAIL_LIST+=("$schema")
  else
    log "  ${GREEN}✓ 성공${NC}"
    SUCCESS=$((SUCCESS + 1))
  fi

  # Job 제출 간격 (연속 제출 시 JobManager 과부하 방지)
  sleep 3
done

# ── 결과 요약 ────────────────────────────────────────────────
echo ""
log "════════════════════════════════"
log "  성공: ${GREEN}${SUCCESS}개${NC}"
log "  실패: ${RED}${FAIL}개${NC}"
if [ ${#FAIL_LIST[@]} -gt 0 ]; then
  log "  실패 목록: ${FAIL_LIST[*]}"
fi
log "════════════════════════════════"

# ── 현재 실행 중인 전체 Job 목록 출력 ────────────────────────
echo ""
log "현재 실행 중인 Job 목록:"
docker exec "$JOBMANAGER_CONTAINER" ./bin/flink list 2>/dev/null \
  | tee -a "$LOG_FILE"

exit $FAIL
