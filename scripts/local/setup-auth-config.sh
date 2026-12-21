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

OUT_PATH="${AUTH_CONFIG_OUT:-${AUTH_CONFIG_FILE:-${ROOT_DIR}/.local/bootstrap/auth-config.json}}"
if [[ "${OUT_PATH}" != /* ]]; then
  OUT_PATH="${ROOT_DIR}/${OUT_PATH}"
fi
HTTP_PORT="${TESSERA_HTTP_PORT:-${INTAKE_PORT:-18090}}"
MAIL_BRIDGE_PORT="${TESSERA_MAIL_BRIDGE_PORT:-8026}"
OAUTH_ISSUER_URL="${OAUTH_ISSUER_URL:-http://localhost:${HTTP_PORT}}"
OAUTH_AUDIENCE="${OAUTH_AUDIENCE:-${OAUTH_ISSUER_URL}}"
PUBLIC_HTTP_ORIGIN="${PUBLIC_HTTP_ORIGIN:-${DEV_WEB_ORIGIN:-http://localhost:5173}}"
PUBLIC_RP_ID="${PUBLIC_RP_ID:-localhost}"
AUTH_TABLE_NAME="${AUTH_TABLE_NAME:-tessera-auth}"
MAIL_BRIDGE_URL="${MAIL_BRIDGE_URL:-http://127.0.0.1:${MAIL_BRIDGE_PORT}/send}"

mkdir -p "$(dirname "${OUT_PATH}")"

if [ -f "${OUT_PATH}" ]; then
  if python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); sys.exit(0 if d.get("signingKeys") and d.get("cookieSecret") and d.get("mailToken") else 1)' "${OUT_PATH}" 2>/dev/null; then
    echo "[setup-auth-config] preserved existing config: ${OUT_PATH}"
    exit 0
  fi
fi

tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

openssl genpkey -algorithm ED25519 -out "${tmp_dir}/priv.pem" 2>/dev/null
openssl pkey -in "${tmp_dir}/priv.pem" -pubout -out "${tmp_dir}/pub.pem" 2>/dev/null

python3 - "${tmp_dir}/priv.pem" "${tmp_dir}/pub.pem" "${OUT_PATH}" \
  "${PUBLIC_HTTP_ORIGIN}" "${OAUTH_ISSUER_URL}" "${OAUTH_AUDIENCE}" \
  "${PUBLIC_RP_ID}" "${AUTH_TABLE_NAME}" "${MAIL_BRIDGE_URL}" <<'PY'
import json
import os
import secrets
import sys
from pathlib import Path

priv_pem = Path(sys.argv[1]).read_text(encoding="ascii")
pub_pem = Path(sys.argv[2]).read_text(encoding="ascii")
out_path = Path(sys.argv[3])
origin, issuer, audience, rp_id, auth_table, mail_url = sys.argv[4:10]

config = {
    "origin": origin,
    "rpId": rp_id,
    "issuer": issuer,
    "audience": audience,
    "table": auth_table,
    "mailUrl": mail_url,
    "mailToken": f"local-mail-{secrets.token_hex(16)}",
    "cookieSecret": secrets.token_hex(32),
    "signingKeys": [
        {
            "kid": "local-dev-1",
            "privateKeyPem": priv_pem,
            "publicKeyPem": pub_pem,
            "active": True,
        }
    ],
    "clients": [
        {
            "clientId": "tessera-local-cli",
            "name": "Tessera Local CLI",
            "redirectUris": [
                "http://localhost:8099/callback",
                "http://127.0.0.1:8099/callback",
            ],
            "allowedGrants": [
                "authorization_code",
                "refresh_token",
                "urn:ietf:params:oauth:grant-type:device_code",
            ],
            "allowedScopes": [
                "openid",
                "prompts:write",
                "tasks:read",
                "steering:write",
                "outlets:write",
                "outlets:read",
            ],
        },
        {
            "clientId": "tessera-mcp-client",
            "name": "Tessera Local MCP Client",
            "redirectUris": [
                "http://localhost:8099/callback",
                "http://127.0.0.1:8099/callback",
            ],
            "allowedGrants": [
                "authorization_code",
                "refresh_token",
                "urn:ietf:params:oauth:grant-type:device_code",
            ],
            "allowedScopes": [
                "openid",
                "prompts:write",
                "tasks:read",
                "steering:write",
                "outlets:write",
                "outlets:read",
            ],
        },
    ],
}

tmp_out = out_path.with_suffix(".json.tmp")
tmp_out.write_text(json.dumps(config, indent=2) + "\n", encoding="utf-8")
os.chmod(tmp_out, 0o600)
tmp_out.replace(out_path)
print(f"[setup-auth-config] wrote {out_path}")
PY
