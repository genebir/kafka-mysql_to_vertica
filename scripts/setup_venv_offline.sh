#!/usr/bin/env bash
# 폐쇄망 venv 구성 — wheelhouse 로 오프라인 설치(인터넷 불필요).
# 사전: requirements.txt + wheelhouse/ 반입.
# 사용:  PYTHON=python3.14 ./scripts/setup_venv_offline.sh
set -euo pipefail
cd "$(dirname "$0")/.."
PY="${PYTHON:-python3}"
[ -d wheelhouse ] || { echo "wheelhouse/ 없음 — 반입 필요"; exit 1; }
"$PY" -m venv .venv
.venv/bin/pip install --no-index --find-links wheelhouse -r requirements.txt
.venv/bin/python -c "import vertica_python,pymysql,kafka; print('OK')"
echo "완료:  ./vsync init  →  값 입력  →  ./vsync tables --env .env.dev  →  ./vsync sync --env .env.dev"
