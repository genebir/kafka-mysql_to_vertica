#!/usr/bin/env bash
# 네이티브 Kafka Connect 워커에 Debezium MySQL 커넥터 플러그인을 설치한다.
# 폐쇄망 우선: 로컬에 받아둔 plugin tar.gz 가 있으면 그걸 쓰고, 없을 때만 다운로드 시도.
# 워커가 여러 대면 각 워커에서 동일하게 실행 → 그 다음 롤링 재시작(이 스크립트는 재시작 안 함).
#
# 사용:
#   sudo ./install-debezium-plugin.sh <PLUGIN_BASE> [DBZ_VER] [SVC_USER]
# 예(오프라인, 로컬 tar 자동탐색):
#   sudo PLUGIN_PATH=/data/kafka-connect/plugins ./install-debezium-plugin.sh
#   sudo ./install-debezium-plugin.sh /data/kafka-connect/plugins 3.5.2.Final kafka
# 명시적으로 tar 지정:
#   sudo TARBALL=/tmp/debezium-connector-mysql-3.5.2.Final-plugin.tar.gz \
#        ./install-debezium-plugin.sh /data/kafka-connect/plugins
set -euo pipefail

PLUGIN_BASE="${1:-${PLUGIN_PATH:-}}"
DBZ_VER="${2:-${DEBEZIUM_VERSION:-3.5.2.Final}}"
SVC_USER="${3:-${CONNECT_USER:-}}"

ARTIFACT="debezium-connector-mysql"
TARNAME="${ARTIFACT}-${DBZ_VER}-plugin.tar.gz"
BASE_URL="https://repo1.maven.org/maven2/io/debezium/${ARTIFACT}"
TARGET_DIR="${PLUGIN_BASE%/}/${ARTIFACT}"

command -v tar >/dev/null || { echo "tar 필요"; exit 1; }

# plugin.path 는 관리솔루션 설치라 디폴트가 아닐 수 있음 → 반드시 지정/확인
if [ -z "$PLUGIN_BASE" ]; then
  echo "PLUGIN_BASE 미지정. 워커의 plugin.path 를 먼저 확인하세요:"
  echo "  ps -ef | grep -i connect-distributed   # 실행 중인 properties 경로 확인"
  echo "  grep -E '^plugin.path' <그 properties>"
  exit 1
fi
[ -d "$PLUGIN_BASE" ] || { echo "plugin.path 디렉터리 없음: $PLUGIN_BASE"; exit 1; }

# 설치 소스(tar) 결정: TARBALL 지정 > 스크립트폴더/상위/현재경로 자동탐색 > 다운로드
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
if [ -z "${TARBALL:-}" ]; then
  for d in "$SCRIPT_DIR/.." "$SCRIPT_DIR" "$PWD"; do
    if [ -f "$d/$TARNAME" ]; then TARBALL="$d/$TARNAME"; break; fi
  done
fi

if [ -n "${TARBALL:-}" ] && [ -f "$TARBALL" ]; then
  echo "· 오프라인 설치(로컬 tar): $TARBALL"
else
  echo "· 로컬 tar 없음 → 다운로드 시도: ${BASE_URL}/${DBZ_VER}/${TARNAME}"
  command -v curl >/dev/null || { echo "curl 없음 + 로컬 tar 없음 → 폐쇄망이면 TARBALL=경로 로 지정하세요"; exit 1; }
  TMP="$(mktemp -d)"; trap 'rm -rf "$TMP"' EXIT
  curl -fSL -o "$TMP/$TARNAME"      "${BASE_URL}/${DBZ_VER}/${TARNAME}"
  curl -fSL -o "$TMP/$TARNAME.sha1" "${BASE_URL}/${DBZ_VER}/${TARNAME}.sha1" || true
  TARBALL="$TMP/$TARNAME"
fi

# sha1 검증: tar 옆에 .sha1 이 있으면 검사(폐쇄망이라 보통 없을 수 있음 → 있을 때만)
if [ -f "${TARBALL}.sha1" ]; then
  echo "→ sha1 검증"
  ( cd "$(dirname "$TARBALL")" && echo "$(cat "${TARBALL}.sha1")  $(basename "$TARBALL")" | sha1sum -c - )
else
  echo "· sha1 파일 없음 → 무결성 검사 생략"
fi

# 서비스 사용자 추정(소유권 맞추기용)
if [ -z "$SVC_USER" ]; then
  SVC_USER="$(ps -o user= -C java 2>/dev/null | sort -u | head -1 || true)"
  [ -n "$SVC_USER" ] && echo "· 서비스 사용자 추정: $SVC_USER" || echo "· 서비스 사용자 추정 실패(소유권 변경 생략)"
fi

# 멱등: 같은 버전 이미 있으면 skip(FORCE=1 로 강제)
if ls "$TARGET_DIR"/${ARTIFACT}-"$DBZ_VER".jar >/dev/null 2>&1 && [ "${FORCE:-}" != "1" ]; then
  echo "이미 설치됨: $TARGET_DIR (${DBZ_VER}). 재설치하려면 FORCE=1."
  exit 0
fi
[ -d "$TARGET_DIR" ] && { echo "· 기존 $TARGET_DIR 교체"; rm -rf "$TARGET_DIR"; }

echo "→ 설치: $PLUGIN_BASE"
tar -xzf "$TARBALL" -C "$PLUGIN_BASE"
[ -n "$SVC_USER" ] && chown -R "$SVC_USER":"$SVC_USER" "$TARGET_DIR" 2>/dev/null || true

echo "✓ 완료: $TARGET_DIR ($(ls "$TARGET_DIR" | wc -l) 개 파일, MySQL JDBC/binlog 드라이버 포함)"
echo
echo "다음 단계:"
echo "  1) (워커 여러 대면) 모든 워커에서 동일 실행"
echo "  2) 워커 재시작 — 관리솔루션 콘솔/CLI 로 롤링 재시작 (systemctl 이 아닐 수 있음)"
echo "  3) 인식 확인:  curl -s http://<worker>:8083/connector-plugins | grep -i mysql"
echo "  4) 등록:       ./scripts/register.sh .env.dev"
