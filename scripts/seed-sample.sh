#!/usr/bin/env bash
# CDC 검증용 샘플 데이터 생성기.
# TB_TIMBAS001~006 에 테스트 행을 넣고(INSERT) → 수정(UPDATE) → 삭제(DELETE) 해서
# Debezium 이 c/u/d 이벤트를 토픽으로 흘리는지 끝까지 확인할 수 있게 한다.
#
# 사용:
#   ./scripts/seed-sample.sh .env.local          # 샘플 INSERT+UPDATE+DELETE 실행
#   ./scripts/seed-sample.sh .env.local clean     # 테스트 행 전부 삭제(원복)
#
# 쓰기 계정은 환경변수로 덮어쓸 수 있다(기본 root):
#   SEED_USER=root SEED_PW=<pw> ./scripts/seed-sample.sh .env.local
#
# 의존: docker (mysql:8 이미지로 클라이언트 실행). 로컬에 mysql 설치 불필요.
set -euo pipefail
cd "$(dirname "$0")/.."

ENV_FILE="${1:-.env.local}"
MODE="${2:-seed}"   # seed | clean
[ -f "$ENV_FILE" ] || { echo "환경파일 없음: $ENV_FILE"; exit 1; }
# CRLF(윈도우 줄바꿈) 방어
set -a; source <(sed 's/\r$//' "$ENV_FILE"); set +a

: "${DB_HOST:?DB_HOST 미설정}"
: "${DB_PORT:?DB_PORT 미설정}"
: "${DB_INCLUDE:?DB_INCLUDE 미설정}"   # 대상 스키마(DB)명

SEED_USER="${SEED_USER:-root}"
SEED_PW="${SEED_PW:-}"
DB="$DB_INCLUDE"

# 테스트 식별 키 (이 값들만 건드린다 → 안전)
K1="CDCTEST01"   # INSERT 후 UPDATE 대상 (검증 끝나도 남김)
K2="CDCTEST02"   # INSERT 후 DELETE 대상

run_sql() {
  docker run --rm -i mysql:8 mysql \
    -h "$DB_HOST" -P "$DB_PORT" -u "$SEED_USER" -p"$SEED_PW" \
    --default-character-set=utf8mb4 "$DB" 2>&1 | grep -v "Using a password" || true
}

# 테스트 행 삭제(공통) — 두 키 모두 제거
clean_sql() {
cat <<SQL
DELETE FROM TB_TIMBAS001 WHERE MSTR_ID IN ('$K1','$K2');
DELETE FROM TB_TIMBAS002 WHERE MSTR_ID IN ('$K1','$K2');
DELETE FROM TB_TIMBAS003 WHERE MSTR_ID IN ('$K1','$K2');
DELETE FROM TB_TIMBAS004 WHERE MSTR_ID IN ('$K1','$K2');
DELETE FROM TB_TIMBAS005 WHERE MSTR_ID IN ('$K1','$K2');
DELETE FROM TB_TIMBAS006 WHERE MSTR_ID IN ('$K1','$K2');
SQL
}

if [ "$MODE" = "clean" ]; then
  echo "→ 테스트 행 삭제(clean): $DB @ $DB_HOST"
  clean_sql | run_sql
  echo "완료: $K1, $K2 제거"
  exit 0
fi

echo "→ 샘플 데이터 생성: $DB @ $DB_HOST (계정: $SEED_USER)"

# 1) 깨끗한 시작을 위해 기존 테스트 행 제거 후 2건씩 INSERT
#    각 테이블 PK 구성이 달라 테이블별로 명시한다.
{
clean_sql
cat <<SQL
-- ===== TB_TIMBAS001 (PK: MSTR_ID) =====
INSERT INTO TB_TIMBAS001 (MSTR_ID,MSTR_NM,USE_YN,RGTR_ID,REG_DT) VALUES
 ('$K1','CDC 테스트 마스터 1','Y','cdc_seed',NOW()),
 ('$K2','CDC 테스트 마스터 2','Y','cdc_seed',NOW());

-- ===== TB_TIMBAS002 (PK: MSTR_ID,LNE_CD,CURV_ORIGN_VL,CURV_LSTSTN_VL,BGNG_LNCR_NO,END_LNCR_NO,UDG_SE_CD) =====
INSERT INTO TB_TIMBAS002 (MSTR_ID,LNE_CD,CURV_ORIGN_VL,CURV_LSTSTN_VL,BGNG_LNCR_NO,END_LNCR_NO,UDG_SE_CD,BGNG_STN_CD,END_STN_CD,CURV_RADS_VL,CURV_DRCTN_CD,RGTR_ID,REG_DT) VALUES
 ('$K1','01',100,200,1,2,'U','ST0001','ST0002',600,'L','cdc_seed',NOW()),
 ('$K2','01',100,200,1,2,'U','ST0003','ST0004',600,'R','cdc_seed',NOW());

-- ===== TB_TIMBAS003 (PK: ... ,TRN_KND_CD) =====
INSERT INTO TB_TIMBAS003 (MSTR_ID,LNE_CD,CURV_ORIGN_VL,CURV_LSTSTN_VL,BGNG_LNCR_NO,END_LNCR_NO,UDG_SE_CD,TRN_KND_CD,CURV_LMT_SPEED_VL,RGTR_ID,REG_DT) VALUES
 ('$K1','01',100,200,1,2,'U','01',80,'cdc_seed',NOW()),
 ('$K2','01',100,200,1,2,'U','02',80,'cdc_seed',NOW());

-- ===== TB_TIMBAS004 (PK: MSTR_ID,ISTL_CLSF_CD,ISTL_UNITY_NO,LNE_CD,UDG_SE_CD,BRDG_ORIGN_VL) =====
INSERT INTO TB_TIMBAS004 (MSTR_ID,ISTL_CLSF_CD,ISTL_UNITY_NO,LNE_CD,UDG_SE_CD,BRDG_ORIGN_VL,BRDG_LSTSTN_VL,RGTR_ID,REG_DT) VALUES
 ('$K1','CLSF01','UNITY00001','01','U',100,200,'cdc_seed',NOW()),
 ('$K2','CLSF01','UNITY00002','01','U',100,200,'cdc_seed',NOW());

-- ===== TB_TIMBAS005 (PK: MSTR_ID,LNE_CD,GRDT_ORIGN_VL,GRDT_LSTSTN_VL,BGNG_LNCR_NO,END_LNCR_NO,UDG_SE_CD) =====
INSERT INTO TB_TIMBAS005 (MSTR_ID,LNE_CD,GRDT_ORIGN_VL,GRDT_LSTSTN_VL,BGNG_LNCR_NO,END_LNCR_NO,UDG_SE_CD,GRDT_VL,RGTR_ID,REG_DT) VALUES
 ('$K1','01',100,200,1,2,'U',50,'cdc_seed',NOW()),
 ('$K2','01',100,200,1,2,'U',50,'cdc_seed',NOW());

-- ===== TB_TIMBAS006 (PK: ... ,TRN_KND_CD) =====
INSERT INTO TB_TIMBAS006 (MSTR_ID,LNE_CD,GRDT_ORIGN_VL,GRDT_LSTSTN_VL,BGNG_LNCR_NO,END_LNCR_NO,UDG_SE_CD,TRN_KND_CD,GRDT_LMT_SPEED_VL,GRDT_LMT_SPEED_VL5,GRDT_LMT_SPEED_VL9,RGTR_ID,REG_DT) VALUES
 ('$K1','01',100,200,1,2,'U','01',60,65,69,'cdc_seed',NOW()),
 ('$K2','01',100,200,1,2,'U','02',60,65,69,'cdc_seed',NOW());
SQL
} | run_sql
echo "  · INSERT 2건씩 완료 ($K1, $K2)"

# 2) UPDATE — K1 행 수정 (값 컬럼 + 수정자/수정일시)
cat <<SQL | run_sql
UPDATE TB_TIMBAS001 SET MSTR_NM='CDC 수정됨', MDFR_ID='cdc_seed', MDFCN_DT=NOW() WHERE MSTR_ID='$K1';
UPDATE TB_TIMBAS002 SET CURV_RADS_VL=999, MDFR_ID='cdc_seed', MDFCN_DT=NOW() WHERE MSTR_ID='$K1';
UPDATE TB_TIMBAS003 SET CURV_LMT_SPEED_VL=120, MDFR_ID='cdc_seed', MDFCN_DT=NOW() WHERE MSTR_ID='$K1';
UPDATE TB_TIMBAS004 SET BRDG_LSTSTN_VL=999, MDFR_ID='cdc_seed', MDFCN_DT=NOW() WHERE MSTR_ID='$K1';
UPDATE TB_TIMBAS005 SET GRDT_VL=999, MDFR_ID='cdc_seed', MDFCN_DT=NOW() WHERE MSTR_ID='$K1';
UPDATE TB_TIMBAS006 SET GRDT_LMT_SPEED_VL=120, MDFR_ID='cdc_seed', MDFCN_DT=NOW() WHERE MSTR_ID='$K1';
SQL
echo "  · UPDATE 완료 ($K1)"

# 3) DELETE — K2 행 삭제
cat <<SQL | run_sql
DELETE FROM TB_TIMBAS001 WHERE MSTR_ID='$K2';
DELETE FROM TB_TIMBAS002 WHERE MSTR_ID='$K2';
DELETE FROM TB_TIMBAS003 WHERE MSTR_ID='$K2';
DELETE FROM TB_TIMBAS004 WHERE MSTR_ID='$K2';
DELETE FROM TB_TIMBAS005 WHERE MSTR_ID='$K2';
DELETE FROM TB_TIMBAS006 WHERE MSTR_ID='$K2';
SQL
echo "  · DELETE 완료 ($K2)"

echo "끝. 토픽 확인: ${TOPIC_PREFIX}.${DB}.TB_TIMBAS00X (op=c/u/d 이벤트가 보여야 정상)"
