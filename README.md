# kafka-mysql_to_vertica — MySQL → Kafka → Vertica CDC 파이프라인

MySQL 변경분(CDC)을 **Debezium**으로 Kafka에 싣고, **`vsync`**(Python)가 **Vertica**로 적재한다.
운영자는 **엑셀 관리파일 하나(`vertica/manage.xlsx`)** 로 수집 대상·컬럼 매핑·타겟 테이블을 제어한다.

```
 MySQL ──binlog──▶ Debezium(Kafka Connect) ──▶ Kafka ──▶ vsync(Python) ──▶ Vertica
  소스               connectors/*.json + .env     topics      COPY FROM STDIN   <SCHEMA>.<T>_RAW + 뷰
```

## 왜 vsync(Python) 인가
Vertica 24.1의 내장 `KafkaSource`는 **Kafka 4.x와 비호환**(`-165 feature not supported`)이라 적재가 안 된다.
그래서 적재는 `kafka-python` 컨슈머 → Vertica `COPY FROM STDIN` 경로를 쓴다. (Debezium 수집은 표준)

## 주요 특징
- **단일 관리파일(Excel)** 로 전 구간 제어 — 수집 테이블·컬럼·rename·타겟 스키마/테이블·Tech값
- **자동화**: 소스 introspect → DDL/매핑 자동, 타입 변환(epoch→TIMESTAMP, decimal 등)
- **멱등 + at-least-once**: COPY 성공 후 오프셋 커밋, 실패 시 재시도/재연결, REJECTED 분리
- **스키마 진화**: 컬럼 추가 시 자동 `ALTER ADD`
- **Tech 컬럼**: `DATA_PRCS_DT`(적재 KST) · `DATA_PRCS_TRGT_PRD_YMD` · `DATA_PRCS_PRGRM_ID` · `DATA_CHG_STTS_CD`(`__op`→I/U/D)
- **Incremental Snapshot**: 신규 테이블 기존데이터 백필(Kafka 시그널)
- **대문자 통일**, Kafka `__` 메타는 테이블에 미저장
- **폐쇄망 대응**: 순수 파이썬 wheel 오프라인 설치

---

## 빠른 시작 (로컬)

```bash
# 0) (선택) 로컬 Kafka Connect
docker compose up -d

# 1) Python 환경
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt

# 2) 설정 파일 — 예제 복사 후 값 입력
cp .env.example .env.local
cp vertica/mysql.conf.example   vertica/mysql.conf
cp vertica/vertica.conf.example vertica/vertica.conf
#   (또는)  ./vsync init   으로 mysql.conf / vertica.conf 템플릿 생성

# 3) 관리파일 생성 → 엑셀 편집(USE_YN/TGT_*/PK_YN/SETTINGS)
./vsync scaffold --db <소스스키마> --tables T1,T2

# 4) 반영 + 적재
./vsync plan                 # 미리보기
./vsync apply                # .env 갱신 + 커넥터 등록 + Vertica 테이블/뷰
./vsync sync --once          # 적재
./vsync view --schema CDC    # 현재상태 뷰(선택)
```

---

## 설정 파일 (배포별, 커밋 안 함)

| 파일 | 역할 | 예제 |
|---|---|---|
| `vertica/mysql.conf` | 소스 MySQL 접속(introspect) | `*.example` |
| `vertica/vertica.conf` | Vertica 접속/대상 | `*.example` |
| `vertica/manage.xlsx` | **단일 관리파일**(수집·매핑·Tech값) | `scaffold`로 생성 |
| `.env.local` / `.env.dev` | Debezium 커넥터 | `.env.example` |

`manage.xlsx`의 [COLUMNS] 시트: `USE_YN, SRC_DB, SRC_TABLE, TGT_SCHEMA, TGT_TABLE, SRC_COLUMN, SRC_TYPE, TGT_COLUMN, PK_YN`
[SETTINGS] 시트: `DATA_PRCS_PRGRM_ID`, `DATA_PRCS_TRGT_PRD_YMD`

---

## `vsync` 명령어

| 명령 | 설명 |
|---|---|
| `init` | mysql.conf / vertica.conf 템플릿 생성 |
| `scaffold --db D --tables T..` | 소스 introspect → manage.xlsx 생성/병합 (`--force` 전체 재생성) |
| `plan` | 반영될 커넥터 include + Vertica DDL 미리보기 |
| `apply` | .env 갱신 + 커넥터 등록 + Vertica 테이블/뷰(create-or-ALTER) |
| `view --tables/--schema/--all` | 현재상태 뷰(`_CURRENT`) 생성 |
| `sync --once/--reset/--interval N/--batch N` | Kafka→Vertica 적재 |
| `precheck` | GTID/signal 상태 점검 + 필요한 SQL 안내 |
| `init-signal --admin-user U --admin-password P` | 백필용 signal 테이블 + 권한 |
| `snapshot --tables/--all` | incremental snapshot 시그널 발사 |
| `apply --snapshot` | 신규 테이블 자동감지 → 백필 시그널 |

공통 옵션 `-e/--env <파일>` (기본 `.env.local`).

### 워크플로
```bash
# 테이블 추가
./vsync scaffold --db <D> --tables <NEW>   # 기존 편집 보존 + 신규만 병합
./vsync apply --snapshot -e .env.dev
./vsync sync -e .env.dev --once

# 컬럼 추가(스키마 진화)
./vsync scaffold --db <D> --tables <T>     # 신규 컬럼만 병합
./vsync apply -e .env.dev                  # RAW 자동 ALTER ADD + 뷰 갱신
./vsync sync -e .env.dev --once
```

---

## 배포

### 폐쇄망 오프라인 의존성
```bash
# (인터넷 되는 곳) wheel 빌드
pip download -r requirements.txt -d wheelhouse/
# (dev) venv 구성
PYTHON=python3 ./scripts/setup_venv_offline.sh
```

### Debezium 플러그인 (네이티브 Kafka Connect)
플러그인 tar(대용량)는 git에 포함하지 않는다. 별도 취득 후 설치:
```bash
# Maven Central 등에서 debezium-connector-mysql-<버전>-plugin.tar.gz 취득 → scripts/ 에 둠
sudo ./scripts/install-debezium-plugin.sh <plugin.path>   # 워커 재시작 필요
```
> 로컬은 `docker-compose.yml`(이미지에 플러그인 내장)로 충분. dev 네이티브는 위 설치 + `.env`의 `CONNECT_URL` 변경.

### 상주화 (systemd)
`deploy/vsync-sync.service`의 `<PATH>/<ENV>/<USER>` 치환 후:
```bash
sudo cp deploy/vsync-sync.service /etc/systemd/system/
sudo systemctl daemon-reload && sudo systemctl enable --now vsync-sync
journalctl -u vsync-sync -f
```

---

## Incremental Snapshot (신규 테이블 기존데이터 백필)

Debezium은 나중에 추가된 테이블의 **기존 데이터를 자동으로 안 가져온다**(변경분만).
watermark 전제가 둘 중 하나여야 한다.

| 경로 | 전제 |
|---|---|
| A. signal 테이블 (권장) | `DBZ_SIGNAL` + debezium INSERT/UPDATE/DELETE 권한 (`vsync init-signal`) |
| B. read.only | MySQL `gtid_mode=ON` + `.env READ_ONLY=true` (소스 무쓰기) |

```bash
./vsync precheck -e .env.dev                 # 상태 점검 + SQL 안내
./vsync init-signal -e .env.dev --admin-user <a> --admin-password <p>
./vsync apply --snapshot -e .env.dev  &&  ./vsync sync -e .env.dev --once
```

---

## 의존성 / 요구사항
- Python 3.9+ — `vertica-python`, `PyMySQL`, `kafka-python`, `openpyxl` (전부 순수 파이썬)
- 소스 MySQL: `binlog_format=ROW`, `binlog_row_image=FULL`, 커넥터 계정 REPLICATION 권한
- 네트워크: MySQL 3306, Kafka 9092, Vertica 5433, Connect 8083

## 참고 (caveat)
- **at-least-once**: 정확히-한번 아님. 이력은 append, 현재상태는 `_CURRENT` 뷰로 정리.
- `_CURRENT` 정렬은 `DATA_PRCS_DT`(적재시각) 기준 — 배치 내 동일PK 다중이벤트 순서엔 한계.
- 타입변경/컬럼삭제는 자동 ALTER 안 함(데이터 안전).
