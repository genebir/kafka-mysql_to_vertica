#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
ENV_FILE="${1:-.env.local}"
set -a; source <(sed 's/\r$//' "$ENV_FILE"); set +a
: "${CONNECT_URL:?}"; : "${CONNECTOR_NAME:?}"
curl -fsS "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status"
echo