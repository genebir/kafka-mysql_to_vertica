#!/usr/bin/env python3
# ============================================================
#  vsync — 단일 관리파일(Excel)로 MySQL→Kafka→Vertica 전체 제어
#
#  관리파일: vertica/manage.xlsx
#    [COLUMNS] 시트 : 수집 대상 컬럼 1행씩
#       USE_YN(Y/N) SRC_DB SRC_TABLE SRC_COLUMN SRC_TYPE TGT_COLUMN PK_YN
#    [SETTINGS] 시트 : KEY / VALUE
#       DATA_PRCS_PRGRM_ID      : 처리 프로그램 ID(상수)
#       DATA_PRCS_TRGT_PRD_YMD  : 처리 대상기간 YYYYMMDD(비우면 적재일자)
#
#  명령:
#    vsync init                 # vertica.conf 템플릿
#    vsync scaffold --db DB --tables T1,T2   # 소스 introspect → manage.xlsx 생성/추가
#    vsync plan                 # 반영될 connector include + Vertica DDL 미리보기
#    vsync apply                # 관리파일 반영: .env(include) 갱신 + 커넥터 등록 + Vertica 테이블
#    vsync sync [--once|--reset|--interval N]   # Kafka→Vertica 적재
#
#  규칙:
#   - Vertica 테이블/컬럼명은 대문자 통일.
#   - Tech 컬럼(소스엔 없음, Vertica 에 추가):
#       DATA_PRCS_DT(적재시각 NOW), DATA_PRCS_TRGT_PRD_YMD, DATA_PRCS_PRGRM_ID,
#       DATA_CHG_STTS_CD = __op → I/U/D
#  의존: vertica-python, PyMySQL, kafka-python, openpyxl
# ============================================================
import os, re, sys, time, json, argparse, subprocess, warnings
from pathlib import Path

warnings.filterwarnings("ignore", category=UserWarning)

ROOT = Path(__file__).resolve().parent.parent
HERE = Path(__file__).resolve().parent
VCONF = HERE / "vertica.conf"
MYSQLCONF = HERE / "mysql.conf"
MANAGE = HERE / "manage.xlsx"

COL_HEADERS = ["USE_YN", "SRC_DB", "SRC_TABLE", "TGT_SCHEMA", "TGT_TABLE",
               "SRC_COLUMN", "SRC_TYPE", "TGT_COLUMN", "PK_YN"]
SET_HEADERS = ["KEY", "VALUE"]
DEFAULT_SETTINGS = {"DATA_PRCS_PRGRM_ID": "KRW_CDC_SYNC", "DATA_PRCS_TRGT_PRD_YMD": ""}

# DATA_CHG_STTS_CD = __op → I/U/D (적재 시 FILLER 로 계산해 저장; __ 컬럼은 테이블에 미저장)
STTS_EXPR = ("CASE \"__op\" WHEN 'c' THEN 'I' WHEN 'r' THEN 'I' "
             "WHEN 'u' THEN 'U' WHEN 'd' THEN 'D' END")


# ---------------- 공통 설정 ----------------
def parse_kv(path):
    d = {}
    for line in Path(path).read_text().splitlines():
        line = line.rstrip("\r").strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            d[k.strip()] = v.strip().strip('"').strip("'")
    return d


def load_env(env_file):
    p = ROOT / env_file if not os.path.isabs(env_file) else Path(env_file)
    if not p.exists():
        sys.exit(f"환경파일 없음: {p}")
    return parse_kv(p)


def load_vconf():
    if not VCONF.exists():
        sys.exit(f"Vertica 설정 없음: {VCONF}  →  'vsync init' 후 값 입력")
    c = parse_kv(VCONF)
    for need in ("host", "database"):
        if not c.get(need):
            sys.exit(f"vertica.conf 의 '{need}' 미입력")
    c.setdefault("port", "5433"); c.setdefault("user", "dbadmin")
    c.setdefault("password", ""); c.setdefault("schema", "CDC")
    c.setdefault("group", "cdc-vertica")
    return c


def load_mysql():
    if not MYSQLCONF.exists():
        sys.exit(f"MySQL 설정 없음: {MYSQLCONF}  →  'vsync init' 후 값 입력")
    c = parse_kv(MYSQLCONF)
    if not c.get("host"):
        sys.exit("mysql.conf 의 'host' 미입력")
    c.setdefault("port", "3306"); c.setdefault("user", ""); c.setdefault("password", "")
    return c


def vconnect(c):
    import vertica_python
    return vertica_python.connect(host=c["host"], port=int(c["port"]), user=c["user"],
                                  password=c["password"], database=c["database"],
                                  tlsmode="disable", autocommit=True)


# ---------------- 타입 매핑 (raw 저장타입, 뷰 변환식) ----------------
def map_raw(col_type):
    ct = col_type.lower()
    dt = ct.split("(")[0].strip()
    def length():
        m = re.search(r"\(([\d,]+)\)", ct)
        return m.group(1) if m else None
    if dt in ("tinyint", "smallint", "mediumint", "int", "integer", "year"):
        return "INT", "{k}"
    if dt == "bigint":
        return "INT8", "{k}"
    if dt in ("decimal", "numeric"):
        return "FLOAT", f'{{k}}::NUMERIC({length() or "18,4"})'
    if dt in ("float", "double", "real"):
        return "FLOAT", "{k}"
    if dt in ("char", "varchar"):
        return f"VARCHAR({length() or '255'})", "{k}"
    if dt in ("tinytext", "text", "enum", "set"):
        return "VARCHAR(65000)", "{k}"
    if dt in ("mediumtext", "longtext", "json"):
        return "LONG VARCHAR", "{k}"
    if dt == "datetime":
        return "INT8", "TO_TIMESTAMP({k}/1000.0)"
    if dt == "timestamp":
        return "VARCHAR(40)", "{k}::TIMESTAMPTZ"
    if dt == "date":
        return "INT", "(DATE '1970-01-01' + {k})"
    if dt == "time":
        return "INT8", "{k}"
    if dt in ("tinyblob", "blob", "mediumblob", "longblob", "binary", "varbinary", "bit"):
        return "LONG VARCHAR", "{k}"
    return "VARCHAR(65000)", "{k}"


# ---------------- MySQL introspect ----------------
def introspect(my, db, tables):
    import pymysql
    conn = pymysql.connect(host=my["host"], port=int(my.get("port", "3306")),
                           user=my["user"], password=my["password"],
                           database="information_schema", connect_timeout=10)
    out = {}
    with conn.cursor() as cur:
        for t in tables:
            cur.execute("SELECT COLUMN_NAME,COLUMN_TYPE,COLUMN_KEY,ORDINAL_POSITION "
                        "FROM COLUMNS WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s ORDER BY ORDINAL_POSITION", (db, t))
            rows = cur.fetchall()
            if rows:
                out[t] = rows
            else:
                print(f"  ! {db}.{t}: 소스에서 못 찾음")
    conn.close()
    return out


# ---------------- 관리파일(xlsx) I/O ----------------
def read_manage():
    if not MANAGE.exists():
        sys.exit(f"관리파일 없음: {MANAGE}  →  'vsync scaffold ...' 로 생성")
    from openpyxl import load_workbook
    wb = load_workbook(MANAGE, read_only=True, data_only=True)
    cols = []
    ws = wb["COLUMNS"]
    head = None
    for row in ws.iter_rows(values_only=True):
        if head is None:
            head = [str(c).strip() if c is not None else "" for c in row]
            continue
        if all(c is None for c in row):
            continue
        rec = {head[i]: (str(row[i]).strip() if i < len(row) and row[i] is not None else "")
               for i in range(len(head))}
        cols.append(rec)
    settings = dict(DEFAULT_SETTINGS)
    if "SETTINGS" in wb.sheetnames:
        sh = False
        for row in wb["SETTINGS"].iter_rows(values_only=True):
            if not sh:
                sh = True; continue
            if row and row[0]:
                settings[str(row[0]).strip()] = ("" if row[1] is None else str(row[1]).strip())
    wb.close()
    return settings, cols


def write_manage(col_rows, settings):
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill
    wb = Workbook()
    ws = wb.active; ws.title = "COLUMNS"
    ws.append(COL_HEADERS)
    for r in col_rows:
        ws.append([r.get(h, "") for h in COL_HEADERS])
    st = wb.create_sheet("SETTINGS")
    st.append(SET_HEADERS)
    for k, v in settings.items():
        st.append([k, v])
    hdr = Font(bold=True); fill = PatternFill("solid", fgColor="DDEBF7")
    for sheet in (ws, st):
        for cell in sheet[1]:
            cell.font = hdr; cell.fill = fill
        sheet.freeze_panes = "A2"
    MANAGE.parent.mkdir(exist_ok=True)
    wb.save(MANAGE)


def grouped(cols):
    """COLUMNS 행 → {(db,table): [row,...]} (입력 순서 유지), USE_YN!=N 만"""
    g = {}
    for r in cols:
        if (r.get("USE_YN") or "Y").upper() == "N":
            continue
        key = (r["SRC_DB"], r["SRC_TABLE"])
        g.setdefault(key, []).append(r)
    return g


# ---------------- DDL 생성 ----------------
# Tech 컬럼: DATA_PRCS_DT/TRGT/PRGRM 은 DEFAULT(KST), DATA_CHG_STTS_CD 는 적재 시 __op→I/U/D 저장.
def tech_default_cols(settings):
    prgrm = (settings.get("DATA_PRCS_PRGRM_ID") or "").replace("'", "''")
    trgt = (settings.get("DATA_PRCS_TRGT_PRD_YMD") or "").strip()
    kst = "NOW() AT TIMEZONE 'Asia/Seoul'"
    trgt_def = f"'{trgt}'" if trgt else f"TO_CHAR({kst}, 'YYYYMMDD')"
    return [
        f'"DATA_PRCS_DT" TIMESTAMP DEFAULT ({kst})',
        f'"DATA_PRCS_TRGT_PRD_YMD" VARCHAR(8) DEFAULT {trgt_def}',
        f'"DATA_PRCS_PRGRM_ID" VARCHAR(30) DEFAULT \'{prgrm}\'',
    ]


def tgt_of(rows, default_schema="CDC"):
    """관리파일의 TGT_SCHEMA/TGT_TABLE (대문자). 비면 기본스키마 + 소스명."""
    r0 = rows[0]
    tsch = (r0.get("TGT_SCHEMA") or default_schema).upper()
    ttbl = (r0.get("TGT_TABLE") or r0["SRC_TABLE"]).upper()
    return tsch, ttbl


def raw_columns(rows, settings):
    """RAW 테이블의 순서있는 [(컬럼명, 정의)]. 소스컬럼 + Tech(DEFAULT) + DATA_CHG_STTS_CD."""
    out = []
    for r in rows:
        src = r["SRC_COLUMN"]
        rt, _ = map_raw(r.get("SRC_TYPE") or "varchar(255)")
        out.append((src, f'"{src}" {rt}'))
    for c in tech_default_cols(settings):          # 순서: DATA_PRCS_DT/TRGT/PRGRM
        out.append((c.split('"')[1], c))
    out.append(("DATA_CHG_STTS_CD", '"DATA_CHG_STTS_CD" VARCHAR(1)'))
    return out


def view_select(rows):
    vsel = []
    for r in rows:
        src = r["SRC_COLUMN"]
        _, expr = map_raw(r.get("SRC_TYPE") or "varchar(255)")
        tgt = (r.get("TGT_COLUMN") or src).upper()
        vsel.append(f'  {expr.format(k=chr(34)+src+chr(34))} AS "{tgt}"')
    vsel += ['  "DATA_PRCS_DT"', '  "DATA_PRCS_TRGT_PRD_YMD"',
             '  "DATA_PRCS_PRGRM_ID"', '  "DATA_CHG_STTS_CD"']
    return vsel


def gen_table_ddl(db, table, rows, settings, default_schema="CDC"):
    tsch, T = tgt_of(rows, default_schema)
    sch = f'"{tsch}"'; R = f'{sch}."{T}_RAW"'; V = f'{sch}."{T}"'
    raw = ",\n".join("  " + d for _, d in raw_columns(rows, settings))
    vsel = ",\n".join(view_select(rows))
    out = [f"-- {db}.{table}  ->  {tsch}.{T}",
           f"CREATE TABLE IF NOT EXISTS {R} (\n{raw}\n);",
           f"CREATE OR REPLACE VIEW {V} AS SELECT\n{vsel}\nFROM {R};"]
    return T, "\n".join(out) + "\n"


def build_ddls(gmap, settings, default_schema="CDC"):
    return [gen_table_ddl(db, t, rows, settings, default_schema) for (db, t), rows in gmap.items()]


# ---------------- .env 갱신 ----------------
def update_env(env_file, updates):
    p = ROOT / env_file if not os.path.isabs(env_file) else Path(env_file)
    lines = p.read_text().splitlines()
    seen = set(); out = []
    for ln in lines:
        s = ln.rstrip("\r")
        m = re.match(r"\s*([A-Za-z_][A-Za-z0-9_]*)\s*=", s)
        if m and m.group(1) in updates:
            k = m.group(1); out.append(f"{k}={updates[k]}"); seen.add(k)
        else:
            out.append(s)
    for k, v in updates.items():
        if k not in seen:
            out.append(f"{k}={v}")
    p.write_text("\n".join(out) + "\n")


# ---------------- 명령 ----------------
def cmd_init(a):
    made = []
    if not MYSQLCONF.exists() or a.force:
        MYSQLCONF.write_text("# MySQL 소스 접속 (scaffold introspect / apply 가 .env 로 반영)\n"
                             "host=\nport=3306\nuser=\npassword=\n")
        made.append(MYSQLCONF)
    if not VCONF.exists() or a.force:
        VCONF.write_text("# Vertica 접속 설정 (chmod 600 권장; 인라인 주석 금지)\n"
                         "host=\nport=5433\nuser=dbadmin\npassword=\ndatabase=\n"
                         "# 적재 스키마(대문자 권장)\nschema=CDC\n"
                         "# Kafka 컨슈머 그룹\ngroup=cdc-vertica\n")
        made.append(VCONF)
    if made:
        for m in made:
            print(f"생성: {m}")
        print("→ 값 입력 후  'vsync scaffold --db <스키마> --tables <T1,T2>'")
    else:
        print("이미 존재 (--force 로 덮어쓰기)")


def cmd_scaffold(a):
    db = a.db or a.schema
    if not db:
        sys.exit("--db(--schema) <스키마명> 필요")
    tables = [t.strip() for t in (a.tables or "").split(",") if t.strip()]
    if not tables:
        sys.exit("--tables T1,T2 필요")
    cols = introspect(load_mysql(), db, tables)
    default_sch = (parse_kv(VCONF).get("schema") if VCONF.exists() else None) or "CDC"
    default_sch = default_sch.upper()
    settings, existing = (DEFAULT_SETTINGS, [])
    if MANAGE.exists():
        settings, existing = read_manage()
    present = {(r["SRC_DB"], r["SRC_TABLE"]) for r in existing}
    have_cols = {}
    for r in existing:
        have_cols.setdefault((r["SRC_DB"], r["SRC_TABLE"]), set()).add(r["SRC_COLUMN"])
    target = {(db, t) for t in tables}
    # --force: 지정 테이블의 기존 행만 교체(편집 초기화). 미지정: 신규 컬럼만 추가(편집 보존).
    rows = [r for r in existing if (r["SRC_DB"], r["SRC_TABLE"]) not in target] if a.force else list(existing)

    def mkrow(name, ctype, key):
        return {"USE_YN": "Y", "SRC_DB": db, "SRC_TABLE": t,
                "TGT_SCHEMA": default_sch, "TGT_TABLE": t.upper(),
                "SRC_COLUMN": name, "SRC_TYPE": ctype, "TGT_COLUMN": name.upper(),
                "PK_YN": "Y" if key == "PRI" else "N"}

    for t in tables:
        if not a.force and (db, t) in present:           # 기존 보존 + 신규 컬럼만 append
            have = have_cols.get((db, t), set())
            added = [mkrow(n, c, k) for n, c, k, _ in cols.get(t, []) if n not in have]
            rows += added
            print(f"  · {db}.{t} 기존 유지" + (f" + 신규컬럼 {len(added)}개" if added else " (변경 없음)"))
            continue
        for name, ctype, key, _ in cols.get(t, []):
            rows.append(mkrow(name, ctype, key))
        print(f"  ✓ {db}.{t} ({len(cols.get(t, []))} 컬럼)")

    # 테이블별로 행 묶기(append된 신규 컬럼이 해당 테이블 옆에 모이도록)
    order, byk = [], {}
    for r in rows:
        k = (r["SRC_DB"], r["SRC_TABLE"])
        if k not in byk:
            byk[k] = []; order.append(k)
        byk[k].append(r)
    rows = [r for k in order for r in byk[k]]
    write_manage(rows, settings)
    print(f"→ {MANAGE} 작성. 엑셀에서 USE_YN/TGT_COLUMN/PK_YN/SETTINGS 편집 후 'vsync apply'")


def cmd_plan(a):
    vconf = load_vconf()
    settings, cols = read_manage()
    gmap = grouped(cols)
    dbs = sorted({db for db, _ in gmap})
    tbls = sorted({f"{db}.{t}" for db, t in gmap})
    print("== Connector 반영 ==")
    print(f"  DB_INCLUDE    = {','.join(dbs)}")
    print(f"  TABLE_INCLUDE = {','.join(tbls)}")
    print("\n== Vertica DDL ==")
    for _, ddl in build_ddls(gmap, settings, vconf["schema"]):
        print(ddl)


def connector_tables(env):
    """현재 커넥터의 table.include.list (신규 테이블 감지용). 실패 시 빈 집합."""
    try:
        import urllib.request
        url = f"{env['CONNECT_URL']}/connectors/{env.get('CONNECTOR_NAME','mysql-cdc-history')}/config"
        cfg = json.load(urllib.request.urlopen(url, timeout=5))
        return {t.strip() for t in cfg.get("table.include.list", "").split(",") if t.strip()}
    except Exception:
        return set()


def cmd_apply(a):
    vconf = load_vconf()
    env = load_env(a.env)
    settings, cols = read_manage()
    gmap = grouped(cols)
    if not gmap:
        sys.exit("관리파일에 활성(USE_YN=Y) 대상이 없습니다")
    dbs = sorted({db for db, _ in gmap})
    tbls = sorted({f"{db}.{t}" for db, t in gmap})
    old_tables = connector_tables(env) if a.snapshot else set()

    print(f"[1/3] .env 갱신 ({a.env}): MySQL 접속 + DB/TABLE include")
    my = load_mysql()
    update_env(a.env, {
        "DB_HOST": my["host"], "DB_PORT": my.get("port", "3306"),
        "DB_USER": my["user"], "DB_PASSWORD": my["password"],
        "DB_INCLUDE": ",".join(dbs), "TABLE_INCLUDE": '"' + ",".join(tbls) + '"'})
    print(f"      DB_INCLUDE={','.join(dbs)}  TABLE_INCLUDE={','.join(tbls)}")

    if not a.no_register:
        print("[2/3] 커넥터 등록(register.sh)")
        r = subprocess.run(["./scripts/register.sh", a.env], cwd=str(ROOT),
                           capture_output=True, text=True)
        print("      " + ("✓ 등록됨" if r.returncode == 0 else f"⚠ 실패: {r.stderr.strip()[:120]}"))
    else:
        print("[2/3] 커넥터 등록 생략(--no-register)")

    # 대상 스키마(여러 개 가능) 전부 생성 + 테이블 create-or-ALTER + 뷰 갱신
    tgt_schemas = sorted({tgt_of(rows, vconf["schema"])[0] for rows in gmap.values()})
    print(f"[3/3] Vertica 테이블/뷰 (스키마: {', '.join(tgt_schemas)})")
    cn = vconnect(vconf); cur = cn.cursor()
    for s in tgt_schemas:
        cur.execute(f'CREATE SCHEMA IF NOT EXISTS "{s}"')
    created = altered = 0
    for (db, t), rows in gmap.items():
        tsch, T = tgt_of(rows, vconf["schema"])
        R = f'"{tsch}"."{T}_RAW"'
        desired = raw_columns(rows, settings)
        cur.execute(f"SELECT column_name FROM v_catalog.columns "
                    f"WHERE table_schema='{tsch}' AND table_name='{T}_RAW'")
        existing = {r[0] for r in cur.fetchall()}
        try:
            if not existing:                                   # 신규 → CREATE
                cols = ",\n  ".join(d for _, d in desired)
                cur.execute(f"CREATE TABLE {R} (\n  {cols}\n)")
                created += 1
            else:                                              # 기존 → 누락 컬럼만 ALTER ADD
                for name, ddl in desired:
                    if name not in existing:
                        cur.execute(f"ALTER TABLE {R} ADD COLUMN {ddl}")
                        altered += 1
                        print(f"      + ALTER {tsch}.{T}_RAW ADD {name}")
            cur.execute(f'CREATE OR REPLACE VIEW "{tsch}"."{T}" AS SELECT\n'
                        + ",\n".join(view_select(rows)) + f"\nFROM {R}")
        except Exception as e:
            print(f"      ! {tsch}.{T}: {str(e)[:80]}")
    cn.close()
    print(f"      ✓ 테이블 생성 {created} / 컬럼추가 {altered} / 뷰 갱신 {len(gmap)}")

    if a.snapshot:
        new = [t for t in tbls if t not in old_tables]
        if new:
            n = send_snapshot_signal(env, new)
            print(f"[4] 신규 테이블 incremental snapshot 시그널: {n}개 → {new}")
        else:
            print("[4] 신규 테이블 없음 — snapshot 시그널 생략")
    print("적재: 'vsync sync'")


def cmd_sync(a):
    from kafka import KafkaConsumer
    env = load_env(a.env); vconf = load_vconf()
    _, cols = read_manage()
    gmap = grouped(cols)
    prefix = env["TOPIC_PREFIX"]
    brokers = [b.strip() for b in env["KAFKA_BOOTSTRAP"].split(",")]
    tt, specs = {}, {}   # topic → (TGT_SCHEMA, RAW테이블) / COPY 컬럼스펙
    for (db, t), rows in gmap.items():
        topic = f"{prefix}.{db}.{t}"
        tsch, ttbl = tgt_of(rows, vconf["schema"])
        tt[topic] = (tsch, f"{ttbl}_RAW")
        srcs = ", ".join(f'"{r["SRC_COLUMN"]}"' for r in rows)
        # 소스컬럼 직접 + __op FILLER → DATA_CHG_STTS_CD 저장(__ 미저장), DATA_PRCS_* 는 DEFAULT
        specs[topic] = f'({srcs}, "__op" FILLER VARCHAR(1), "DATA_CHG_STTS_CD" AS {STTS_EXPR})'

    cur = vconnect(vconf).cursor()

    def log(m): print(f"{time.strftime('%H:%M:%S')} {m}", flush=True)

    if a.reset:
        from kafka import TopicPartition, OffsetAndMetadata
        tmp = KafkaConsumer(bootstrap_servers=brokers, group_id=vconf["group"], enable_auto_commit=False)
        tps = [TopicPartition(t, p) for t in tt for p in (tmp.partitions_for_topic(t) or [])]
        begins = tmp.beginning_offsets(tps)
        nf = len(OffsetAndMetadata._fields)
        mk = lambda o: (OffsetAndMetadata(o, "", -1) if nf == 3 else OffsetAndMetadata(o, ""))
        tmp.commit({tp: mk(o) for tp, o in begins.items()}); tmp.close()
        log(f"오프셋 reset → earliest ({len(tps)} 파티션)")

    cons = KafkaConsumer(*tt.keys(), bootstrap_servers=brokers, auto_offset_reset="earliest",
                         enable_auto_commit=False, group_id=vconf["group"], max_poll_records=a.batch)
    log(f"sync: {len(tt)} 토픽 → {vconf['host']} ({'once' if a.once else 'loop'})")
    total, empty = 0, 0

    def flush(batches):
        nonlocal cur
        n = 0
        for topic, lines in batches.items():
            if not lines:
                continue
            tsch, raw = tt[topic]
            # REJECTED DATA: 불량행은 <RAW>_REJ 로, 배치 전체는 죽지 않음
            cur.copy(f'COPY "{tsch}"."{raw}" {specs[topic]} FROM STDIN PARSER fjsonparser() '
                     f'REJECTED DATA AS TABLE "{tsch}"."{raw}_REJ"', "\n".join(lines))
            n += len(lines)
        return n

    try:
        while True:
            recs = cons.poll(timeout_ms=2000)
            if not recs:
                empty += 1
                if a.once and empty >= 2:
                    break
                if not a.once and a.interval:
                    time.sleep(a.interval)
                continue
            empty = 0
            batches = {}
            for tp, msgs in recs.items():
                if tp.topic not in tt:
                    continue
                for m in msgs:
                    v = m.value
                    if not v:
                        continue
                    s = v.decode() if isinstance(v, bytes) else v
                    if s.strip() in ("", "null"):     # tombstone 제외
                        continue
                    batches.setdefault(tp.topic, []).append(s)
            # COPY → 성공 시에만 오프셋 커밋(at-least-once). 전이오류는 재연결/재시도.
            n = 0
            for attempt in range(4):
                try:
                    n = flush(batches)
                    break
                except Exception as e:
                    if attempt == 3:
                        log(f"✗ COPY 실패(재시도 소진) — 종료. 재시작 시 미커밋분 재처리: {str(e)[:120]}")
                        raise
                    log(f"⚠ COPY 실패(시도 {attempt+1}/4) 재연결: {str(e)[:90]}")
                    time.sleep(2 ** attempt)
                    try:
                        cur = vconnect(vconf).cursor()
                    except Exception:
                        pass
            if n:
                cons.commit(); total += n; log(f"+{n} (누적 {total})")
    except KeyboardInterrupt:
        log("중단")
    finally:
        cons.close()
    log(f"종료 — 총 {total} 건")


def cmd_view(a):
    """현재상태 뷰(<T>_CURRENT) 생성 — 특정 테이블(--tables) 또는 스키마(--schema) 또는 전체(--all)."""
    if not (a.tables or a.schema or a.all):
        sys.exit("--tables T1,T2 / --schema SCHEMA / --all 중 하나 필요")
    vconf = load_vconf(); _, cols = read_manage()
    gmap = grouped(cols)
    want = {x.strip().upper() for x in a.tables.split(",") if x.strip()} if a.tables else None
    sch = a.schema.upper() if a.schema else None
    sel = []
    for (db, t), rows in gmap.items():
        tsch, T = tgt_of(rows, vconf["schema"])
        if sch and tsch != sch:
            continue
        if want and T not in want and t.upper() not in want:
            continue
        sel.append((tsch, T, rows))
    if not sel:
        sys.exit("대상 없음 — 필터 확인")
    cn = vconnect(vconf); cur = cn.cursor()
    made = skipped = 0
    for tsch, T, rows in sel:
        pk = [(r.get("TGT_COLUMN") or r["SRC_COLUMN"]).upper() for r in rows if (r.get("PK_YN") or "N").upper() == "Y"]
        if not pk:
            print(f"  ! {tsch}.{T}: PK_YN 없음 — 생략"); skipped += 1; continue
        part = ", ".join(f'"{c}"' for c in pk)
        outc = [(r.get("TGT_COLUMN") or r["SRC_COLUMN"]).upper() for r in rows] + \
               ["DATA_PRCS_DT", "DATA_PRCS_TRGT_PRD_YMD", "DATA_PRCS_PRGRM_ID", "DATA_CHG_STTS_CD"]
        cols_sql = ", ".join(f'"{c}"' for c in outc)
        try:
            cur.execute(f'CREATE OR REPLACE VIEW "{tsch}"."{T}_CURRENT" AS SELECT {cols_sql} FROM (\n'
                        f'  SELECT t.*, ROW_NUMBER() OVER (PARTITION BY {part} ORDER BY "DATA_PRCS_DT" DESC) RN\n'
                        f'  FROM "{tsch}"."{T}" t\n) s WHERE RN=1 AND "DATA_CHG_STTS_CD" <> \'D\'')
            print(f"  ✓ {tsch}.{T}_CURRENT  (PK: {', '.join(pk)})"); made += 1
        except Exception as e:
            print(f"  ! {tsch}.{T}_CURRENT: {str(e)[:90]}"); skipped += 1
    cn.close()
    print(f"현재상태 뷰: 생성 {made} / 생략 {skipped}")


def cmd_precheck(a):
    """dev MySQL 점검: GTID 상태 + signal 테이블 유무 → 백필 셋업 경로 안내."""
    env = load_env(a.env); my = load_mysql()
    import pymysql
    conn = pymysql.connect(host=my["host"], port=int(my.get("port", "3306")),
                           user=my["user"], password=my["password"], connect_timeout=10)
    cur = conn.cursor()
    cur.execute("SELECT @@global.gtid_mode, @@global.enforce_gtid_consistency")
    gtid, enf = cur.fetchone()
    sig = env.get("SIGNAL_TABLE", "")
    duser = env.get("DB_USER", my["user"]) or "debezium"
    exists = False
    if "." in sig:
        sdb, stb = sig.split(".", 1)
        cur.execute("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=%s AND table_name=%s", (sdb, stb))
        exists = cur.fetchone()[0] > 0
    conn.close()
    print(f"GTID      : gtid_mode={gtid}, enforce_gtid_consistency={enf}")
    print(f"SIGNAL_TBL: {sig}  (존재={exists})")
    print("-" * 50)
    if str(gtid).upper() == "ON":
        print("✅ 경로 B 가능 — 소스 무쓰기:")
        print("   .env 에  READ_ONLY=true  설정 후  vsync apply  (signal 테이블/권한 불필요)")
    else:
        print("→ 경로 A (GTID OFF): signal 테이블 + 권한 필요")
    if "." in sig and (not exists or str(gtid).upper() != "ON"):
        sdb, stb = sig.split(".", 1)
        print("   아래 SQL 1회 실행 (GRANT OPTION 가진 관리자 계정):")
        print(f"     CREATE TABLE IF NOT EXISTS `{sdb}`.`{stb}` (id VARCHAR(42) PRIMARY KEY, type VARCHAR(32) NOT NULL, data VARCHAR(2048));")
        print(f"     GRANT INSERT, UPDATE, DELETE ON `{sdb}`.`{stb}` TO `{duser}`@`%`;  FLUSH PRIVILEGES;")
    print("-" * 50)
    print("두 경우 모두 대비: 위 signal 테이블+권한이면 GTID 상태와 무관하게 백필 동작.")


def cmd_init_signal(a):
    """signal 테이블 생성 + debezium 권한 부여. CREATE/GRANT 권한 가진 admin 계정 필요."""
    env = load_env(a.env); my = load_mysql()
    sig = env.get("SIGNAL_TABLE", "")
    if "." not in sig:
        sys.exit(".env 의 SIGNAL_TABLE=db.table 가 필요합니다")
    sdb, stb = sig.split(".", 1)
    duser = env.get("DB_USER", "debezium") or "debezium"
    auser = a.admin_user or my["user"]
    apw = a.admin_password if a.admin_password is not None else my["password"]
    if not auser:
        sys.exit("--admin-user/--admin-password (CREATE+GRANT 권한 계정) 필요")
    import pymysql
    conn = pymysql.connect(host=my["host"], port=int(my.get("port", "3306")),
                           user=auser, password=apw or "", connect_timeout=10)
    cur = conn.cursor()
    try:
        cur.execute(f"CREATE TABLE IF NOT EXISTS `{sdb}`.`{stb}` "
                    f"(id VARCHAR(42) NOT NULL PRIMARY KEY, type VARCHAR(32) NOT NULL, data VARCHAR(2048) NULL)")
        print(f"✓ signal 테이블 준비: {sig}")
    except Exception as e:
        print(f"✗ CREATE 실패: {e}")
    grant = f"GRANT INSERT, UPDATE, DELETE ON `{sdb}`.`{stb}` TO `{duser}`@`%`"
    try:
        cur.execute(grant); cur.execute("FLUSH PRIVILEGES")
        print(f"✓ 권한 부여: {duser}@% (INSERT/UPDATE/DELETE on {sig})")
    except Exception as e:
        print(f"✗ GRANT 실패({str(e)[:60]}) — GRANT OPTION 가진 계정으로 아래 직접 실행:")
        print(f"   {grant};  FLUSH PRIVILEGES;")
    conn.close()
    print("→ 준비되면  vsync apply --snapshot  로 신규 테이블 백필")


# ---------------- Incremental Snapshot (시그널) ----------------
def send_snapshot_signal(env, tables):
    """Debezium Kafka 시그널 채널로 execute-snapshot(incremental) 발사."""
    if not tables:
        return 0
    from kafka import KafkaProducer
    from kafka.admin import KafkaAdminClient, NewTopic
    prefix = env["TOPIC_PREFIX"]
    brokers = [b.strip() for b in env["KAFKA_BOOTSTRAP"].split(",")]
    topic = f"_signal.{prefix}"
    # 시그널 토픽 보장(브로커 auto-create 꺼져있을 수 있음)
    try:
        adm = KafkaAdminClient(bootstrap_servers=brokers)
        adm.create_topics([NewTopic(topic, num_partitions=1,
                                    replication_factor=int(env.get("TOPIC_RF", "1")))])
        adm.close()
    except Exception:
        pass  # 이미 있으면 무시
    payload = json.dumps({"type": "execute-snapshot",
                          "data": {"data-collections": tables, "type": "incremental"}})
    p = KafkaProducer(bootstrap_servers=brokers)
    p.send(topic, key=prefix.encode(), value=payload.encode())   # key=서버명(topic.prefix)
    p.flush(); p.close()
    return len(tables)


def cmd_snapshot(a):
    env = load_env(a.env)
    _, cols = read_manage()
    gmap = grouped(cols)
    allt = [f"{db}.{t}" for (db, t) in gmap]
    if a.all:
        tables = allt
    else:
        want = {x.strip() for x in (a.tables or "").split(",") if x.strip()}
        tables = [x for x in allt if x.split(".")[-1] in want or x in want]
    if not tables:
        sys.exit("대상 없음 — --tables T1,T2 또는 --all")
    n = send_snapshot_signal(env, tables)
    print(f"✓ incremental snapshot 시그널 발사: {n}개 → {tables}")
    print("  (Debezium 이 watermark 가능해야 실행됨: debezium INSERT 권한 on signal 테이블, 또는 read.only+GTID)")


def main():
    ap = argparse.ArgumentParser(prog="vsync", description="관리파일(Excel) 기반 MySQL→Kafka→Vertica")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("init"); p.add_argument("--force", action="store_true"); p.set_defaults(fn=cmd_init)
    p = sub.add_parser("scaffold")
    p.add_argument("--db"); p.add_argument("--schema"); p.add_argument("--tables")
    p.add_argument("--force", action="store_true"); p.set_defaults(fn=cmd_scaffold)
    p = sub.add_parser("plan"); p.add_argument("-e", "--env", default=".env.local"); p.set_defaults(fn=cmd_plan)
    p = sub.add_parser("precheck"); p.add_argument("-e", "--env", default=".env.local"); p.set_defaults(fn=cmd_precheck)
    p = sub.add_parser("init-signal"); p.add_argument("-e", "--env", default=".env.local")
    p.add_argument("--admin-user"); p.add_argument("--admin-password"); p.set_defaults(fn=cmd_init_signal)
    p = sub.add_parser("apply"); p.add_argument("-e", "--env", default=".env.local")
    p.add_argument("--no-register", action="store_true")
    p.add_argument("--snapshot", action="store_true", help="신규 테이블 자동감지 → incremental snapshot 시그널")
    p.set_defaults(fn=cmd_apply)
    p = sub.add_parser("snapshot"); p.add_argument("-e", "--env", default=".env.local")
    p.add_argument("--tables", help="대상 테이블(콤마)"); p.add_argument("--all", action="store_true")
    p.set_defaults(fn=cmd_snapshot)
    p = sub.add_parser("view"); p.add_argument("-e", "--env", default=".env.local")
    p.add_argument("--tables", help="대상 타겟 테이블(콤마)"); p.add_argument("--schema", help="타겟 스키마 전체")
    p.add_argument("--all", action="store_true"); p.set_defaults(fn=cmd_view)
    p = sub.add_parser("sync"); p.add_argument("-e", "--env", default=".env.local")
    p.add_argument("--once", action="store_true"); p.add_argument("--reset", action="store_true")
    p.add_argument("--interval", type=int, default=0); p.add_argument("--batch", type=int, default=2000)
    p.set_defaults(fn=cmd_sync)
    a = ap.parse_args(); a.fn(a)


if __name__ == "__main__":
    main()
