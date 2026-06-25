#!/usr/bin/env bash
# 커넥터를 Connect 에 등록/갱신한다. PUT 이라 여러 번 돌려도 안전(멱등).
#
# 사용:
#   ./scripts/register.sh .env.local     # 로컬
#   ./scripts/register.sh .env.dev       # 개발서버
#
# 의존: bash, curl, envsubst(gettext). 둘 다 RHEL/Ubuntu 기본 제공.
set -euo pipefail
cd "$(dirname "$0")/.."

ENV_FILE="${1:-.env.local}"
[ -f "$ENV_FILE" ] || { echo "환경파일 없음: $ENV_FILE"; exit 1; }
# CRLF(윈도우 줄바꿈) 방어: \r 가 값에 섞이면 경로/URL 이 깨진다.
set -a; source <(sed 's/\r$//' "$ENV_FILE"); set +a

: "${CONNECT_URL:?CONNECT_URL 미설정}"
: "${CONNECTOR_NAME:?CONNECTOR_NAME 미설정}"

TEMPLATE="connectors/${CONNECTOR_NAME}.json"
[ -f "$TEMPLATE" ] || { echo "템플릿 없음: $TEMPLATE"; exit 1; }

RENDERED="$(mktemp)"; trap 'rm -f "$RENDERED"' EXIT

# 명시한 변수만 치환 → Connect config-provider 의 ${file:...} 같은 건 그대로 보존
envsubst '${DB_HOST} ${DB_PORT} ${DB_USER} ${DB_PASSWORD} ${DB_SERVER_ID} ${TOPIC_PREFIX} ${DB_INCLUDE} ${TABLE_INCLUDE} ${KAFKA_BOOTSTRAP} ${SNAPSHOT_MODE} ${TOPIC_RF} ${SIGNAL_TABLE} ${READ_ONLY}' \
  < "$TEMPLATE" > "$RENDERED"

echo "→ ${CONNECTOR_NAME} 배포 대상: ${CONNECT_URL}"
curl -fsS -X PUT \
  "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/config" \
  -H "Content-Type: application/json" \
  --data @"$RENDERED"
echo
echo "→ 상태:"
curl -fsS "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status"
echo
