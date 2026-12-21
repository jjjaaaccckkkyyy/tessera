#!/usr/bin/env python3
"""Idempotently register the public PKCE `tessera-web` OAuth client in auth-config.json."""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

CLIENT_ID = "tessera-web"
WEB_CLIENT = {
    "clientId": CLIENT_ID,
    "name": "Tessera Web Workspace",
    "redirectUris": [
        "http://localhost:5173/callback",
        "http://127.0.0.1:5173/callback",
        "http://localhost:4173/callback",
        "http://127.0.0.1:4173/callback",
    ],
    "allowedGrants": [
        "authorization_code",
        "refresh_token",
    ],
    "allowedScopes": [
        "openid",
        "prompts:write",
        "tasks:read",
        "steering:write",
        "outlets:write",
        "outlets:read",
    ],
}


def default_config_path() -> Path:
    env_override = os.environ.get("AUTH_CONFIG_OUT") or os.environ.get("AUTH_CONFIG_FILE")
    if env_override:
        return Path(env_override)
    repo_root = Path(__file__).resolve().parents[2]
    return repo_root / ".local" / "bootstrap" / "auth-config.json"


def ensure_web_client(config_path: Path, web_origin: str | None = None) -> tuple[str, bool]:
    if not config_path.exists():
        config_path.parent.mkdir(parents=True, exist_ok=True)
        print(
            f"[bootstrap-web-auth] missing auth config at {config_path}; "
            "run scripts/local/setup-auth-config.sh first",
            file=sys.stderr,
        )
        raise SystemExit(1)

    data = json.loads(config_path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        print(
            f"[bootstrap-web-auth] invalid auth config at {config_path}: expected JSON object",
            file=sys.stderr,
        )
        raise SystemExit(1)

    origin_changed = False
    if web_origin:
        normalized = web_origin.rstrip("/")
        current_origin = data.get("origin")
        if current_origin and not data.get("issuer"):
            data["issuer"] = current_origin
            origin_changed = True
        if current_origin and not data.get("audience"):
            data["audience"] = data.get("issuer", current_origin)
            origin_changed = True
        if current_origin != normalized:
            data["origin"] = normalized
            origin_changed = True

    clients = data.get("clients")
    if clients is None:
        clients = []
        data["clients"] = clients
    elif not isinstance(clients, list):
        print(
            f"[bootstrap-web-auth] invalid auth config at {config_path}: 'clients' must be a list",
            file=sys.stderr,
        )
        raise SystemExit(1)

    for idx, entry in enumerate(clients):
        if isinstance(entry, dict) and entry.get("clientId") == CLIENT_ID:
            if entry == WEB_CLIENT:
                status = "unchanged"
            else:
                clients[idx] = dict(WEB_CLIENT)
                status = "updated"
            break
    else:
        clients.append(dict(WEB_CLIENT))
        status = "registered"

    if status != "unchanged" or origin_changed:
        tmp_path = config_path.with_suffix(config_path.suffix + ".tmp")
        tmp_path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
        os.chmod(tmp_path, 0o600)
        tmp_path.replace(config_path)
    return status, origin_changed


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Idempotently register the public PKCE tessera-web client in auth-config.json."
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=default_config_path(),
        help="Path to auth-config.json (defaults to AUTH_CONFIG_OUT, AUTH_CONFIG_FILE, or .local/bootstrap/auth-config.json)",
    )
    parser.add_argument(
        "--web-origin",
        default=os.environ.get("DEV_WEB_ORIGIN", "http://localhost:5173"),
        help="Browser origin for WebAuthn/CSRF checks (defaults to DEV_WEB_ORIGIN or http://localhost:5173)",
    )
    args = parser.parse_args()
    status, origin_changed = ensure_web_client(args.config, args.web_origin)
    suffix = " (origin updated)" if origin_changed else ""
    print(f"[bootstrap-web-auth] {CLIENT_ID} {status}{suffix} in {args.config}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
