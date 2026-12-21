#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
ENV_FILE="${TESSERA_ENV_FILE:-${ROOT_DIR}/.env}"
if [ "${TESSERA_NO_DOTENV:-0}" != "1" ] && [ -f "${ENV_FILE}" ]; then
  set -a
  # shellcheck disable=SC1090
  source "${ENV_FILE}"
  set +a
fi

git -C "${ROOT_DIR}" config core.hooksPath .githooks
"${SCRIPT_DIR}/setup-localstack.sh"
"${SCRIPT_DIR}/setup-auth-config.sh"
python3 "${SCRIPT_DIR}/bootstrap-web-auth.py"
