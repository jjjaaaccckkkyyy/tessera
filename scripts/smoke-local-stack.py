#!/usr/bin/env python3
"""End-to-end verification of Tessera host binaries against Docker Compose dependent services."""

import argparse
import base64
from collections import deque
import hashlib
import http.client
import json
import os
import re
import secrets
import signal
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
HTTP_PORT = int(os.environ.get("TESSERA_HTTP_PORT", "18090"))
MCP_PORT = int(os.environ.get("TESSERA_MCP_PORT", "18091"))
WORKER_HEALTH_PORT = int(os.environ.get("TESSERA_WORKER_HEALTH_PORT", "18092"))
REDIS_PORT = int(os.environ.get("TESSERA_REDIS_PORT", "16382"))
LOCALSTACK_PORT = int(os.environ.get("TESSERA_LOCALSTACK_PORT", "14566"))
MAILPIT_UI_PORT = int(os.environ.get("TESSERA_MAILPIT_UI_PORT", "8025"))
OPENROUTER_MODEL = os.environ.get("OPENROUTER_MODEL", "openai/gpt-4o-mini")

HTTP_BASE = f"http://localhost:{HTTP_PORT}"
MCP_BASE = f"http://localhost:{MCP_PORT}"
WORKER_HEALTH_BASE = f"http://127.0.0.1:{WORKER_HEALTH_PORT}"
MAILPIT_BASE = f"http://127.0.0.1:{MAILPIT_UI_PORT}"
AUTH_CONFIG_FILE = ROOT / ".local" / "bootstrap" / "auth-config.json"


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


NO_REDIRECT_OPENER = urllib.request.build_opener(NoRedirect)


def req_raw(method, url, headers=None, body=None, follow_redirects=True, timeout=20):
    hdrs = dict(headers or {})
    data = None
    if body is not None:
        if isinstance(body, (dict, list)):
            data = json.dumps(body).encode("utf-8")
            hdrs.setdefault("Content-Type", "application/json")
        elif isinstance(body, str):
            data = body.encode("utf-8")
        else:
            data = body
    r = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    opener = urllib.request.urlopen if follow_redirects else NO_REDIRECT_OPENER.open
    try:
        with opener(r, timeout=timeout) as resp:
            return resp.status, dict(resp.headers.items()), resp.read(), resp.headers.get_all("Set-Cookie") or []
    except urllib.error.HTTPError as exc:
        return exc.code, dict(exc.headers.items()), exc.read(), exc.headers.get_all("Set-Cookie") or []


def parse_cookies(set_cookies):
    jar = {}
    for raw in set_cookies:
        pair = raw.split(";", 1)[0]
        if "=" in pair:
            k, v = pair.split("=", 1)
            jar[k.strip()] = v.strip()
    return jar


def wait_ready(url, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            st, _, _, _ = req_raw("GET", url, timeout=3)
            if st == 200:
                return
        except Exception:
            pass
        time.sleep(0.25)
    raise AssertionError(f"timed out waiting for {url}")


def base_env():
    # Minimal sanitized env so no stray host API keys leak into HTTP/MCP processes.
    env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": os.environ.get("HOME", "/tmp"),
        "TESSERA_NO_DOTENV": "1",
        "RUST_LOG": os.environ.get("RUST_LOG", "info"),
        "AWS_REGION": "us-east-1",
        "AWS_ACCESS_KEY_ID": "test",
        "AWS_SECRET_ACCESS_KEY": "test",
        "REDIS_URI": f"redis://127.0.0.1:{REDIS_PORT}/24",
        "ENVELOPE_QUEUE_URL": f"http://127.0.0.1:{LOCALSTACK_PORT}/000000000000/tessera-envelopes",
        "S3_CLAIM_CHECK_BUCKET": "tessera-claim-check",
        "RUN_SQS_S3_ENDPOINT_URL": f"http://127.0.0.1:{LOCALSTACK_PORT}",
    }
    log_format = os.environ.get("LOG_FORMAT")
    if log_format is not None:
        env["LOG_FORMAT"] = log_format
    return env


def start_stderr_tee(name, proc, log_dir, stream_logs):
    tail = deque(maxlen=80)
    log_path = log_dir / f"{name}.log"

    def _pump():
        with log_path.open("a", encoding="utf-8") as fh:
            assert proc.stderr is not None
            for line in proc.stderr:
                tail.append(line)
                fh.write(line)
                fh.flush()
                if stream_logs:
                    sys.stderr.write(f"[{name}] {line}")
                    sys.stderr.flush()

    t = threading.Thread(target=_pump, name=f"stderr-tee-{name}", daemon=True)
    t.start()
    return (t, tail)


def finish_stderr_tee(tee):
    if tee is None:
        return ""
    thread, tail = tee
    thread.join(timeout=2)
    return "".join(tail)


def spawn_http():
    env = base_env()
    env.update(
        {
            "INTAKE_PORT": str(HTTP_PORT),
            "AUTH_CONFIG_FILE": str(AUTH_CONFIG_FILE),
        }
    )
    assert "OPENROUTER_API_KEY" not in env
    assert "INTAKE_ENABLED_PROVIDERS" not in env
    assert "OPENROUTER_MODEL" not in env
    return subprocess.Popen(
        [str(ROOT / "target" / "debug" / "tessera-http")],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
    )


def spawn_worker():
    api_key = os.environ.get("OPENROUTER_API_KEY", "").strip()
    if not api_key:
        raise RuntimeError("OPENROUTER_API_KEY must be set in the environment to run the live LLM smoke test")
    env = base_env()
    env.update(
        {
            "WORKER_HEALTH_PORT": str(WORKER_HEALTH_PORT),
            "CONTEXT_TABLE": "tessera-context",
            "OPENROUTER_API_KEY": api_key,
            "OPENROUTER_MODEL": OPENROUTER_MODEL,
        }
    )
    base_url = os.environ.get("OPENROUTER_BASE_URL", "").strip()
    if base_url:
        env["OPENROUTER_BASE_URL"] = base_url
    assert "AUTH_CONFIG_FILE" not in env
    return subprocess.Popen(
        [str(ROOT / "target" / "debug" / "tessera-worker")],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
    )


def spawn_mcp():
    env = base_env()
    env.update(
        {
            "MCP_SERVER_PORT": str(MCP_PORT),
            "MCP_PUBLIC_URL": MCP_BASE,
            "OAUTH_ISSUER_URL": HTTP_BASE,
            "OAUTH_AUDIENCE": HTTP_BASE,
            "OAUTH_JWKS_URL": f"{HTTP_BASE}/.well-known/jwks.json",
            "MCP_ALLOWED_ORIGINS": f"{HTTP_BASE},{MCP_BASE},http://127.0.0.1:{HTTP_PORT},http://127.0.0.1:{MCP_PORT}",
            "AUTH_TABLE_NAME": "tessera-auth",
            "INTAKE_ENABLED_PROVIDERS": "openrouter",
            "OPENROUTER_MODEL": OPENROUTER_MODEL,
        }
    )
    assert "OPENROUTER_API_KEY" not in env and "AUTH_CONFIG_FILE" not in env
    return subprocess.Popen(
        [str(ROOT / "target" / "debug" / "tessera-mcp-server")],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
    )


def stop_proc(proc):
    if proc is None or proc.poll() is not None:
        return
    proc.send_signal(signal.SIGTERM)
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)


def wait_for_otp_code(email, after_ids, timeout=15):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        status, _, body, _ = req_raw("GET", f"{MAILPIT_BASE}/api/v1/messages")
        if status == 200:
            data = json.loads(body.decode("utf-8"))
            for msg in data.get("messages", []):
                mid = msg["ID"]
                if mid in after_ids:
                    continue
                to_addrs = [t.get("Address", "").lower() for t in msg.get("To", [])]
                if email.lower() not in to_addrs:
                    continue
                st2, _, detail_body, _ = req_raw("GET", f"{MAILPIT_BASE}/api/v1/message/{mid}")
                if st2 == 200:
                    detail = json.loads(detail_body.decode("utf-8"))
                    m = re.search(r"\b(\d{6})\b", detail.get("Text", ""))
                    if m:
                        after_ids.add(mid)
                        return m.group(1)
        time.sleep(0.25)
    raise AssertionError(f"timed out waiting for OTP email to {email} in Mailpit")


def mint_oauth_token(email, client_id="tessera-mcp-client"):
    status, _, body, _ = req_raw("GET", f"{MAILPIT_BASE}/api/v1/messages")
    seen_ids = set()
    if status == 200:
        seen_ids = {m["ID"] for m in json.loads(body.decode("utf-8")).get("messages", [])}

    st, _, body, _ = req_raw("POST", f"{HTTP_BASE}/identity/otp/start", body={"email": email})
    assert st == 200, f"otp/start failed: {st} {body}"
    challenge_id = json.loads(body.decode("utf-8"))["challengeId"]

    code = wait_for_otp_code(email, seen_ids)

    st, _, body, set_cookies = req_raw(
        "POST",
        f"{HTTP_BASE}/identity/otp/verify",
        body={"challengeId": challenge_id, "code": code},
    )
    assert st == 200, f"otp/verify failed: {st} {body}"
    sub = json.loads(body.decode("utf-8"))["sub"]
    cookies = parse_cookies(set_cookies)
    assert "tessera_session" in cookies and "tessera_csrf" in cookies

    verifier = secrets.token_urlsafe(48)
    challenge = (
        base64.urlsafe_b64encode(hashlib.sha256(verifier.encode("ascii")).digest())
        .rstrip(b"=")
        .decode("ascii")
    )
    redirect_uri = "http://localhost:8099/callback"
    form = urllib.parse.urlencode(
        {
            "response_type": "code",
            "client_id": client_id,
            "redirect_uri": redirect_uri,
            "code_challenge": challenge,
            "code_challenge_method": "S256",
            "scope": "openid prompts:write tasks:read steering:write outlets:write outlets:read",
            "state": "smoke-state",
        }
    )
    cookie_hdr = f"tessera_session={cookies['tessera_session']}; tessera_csrf={cookies['tessera_csrf']}"
    auth_origin = HTTP_BASE
    if AUTH_CONFIG_FILE.exists():
        try:
            auth_origin = json.loads(AUTH_CONFIG_FILE.read_text(encoding="utf-8")).get("origin") or HTTP_BASE
        except (OSError, json.JSONDecodeError):
            auth_origin = HTTP_BASE
    st, hdrs, body, _ = req_raw(
        "POST",
        f"{HTTP_BASE}/oauth/authorize",
        headers={
            "Content-Type": "application/x-www-form-urlencoded",
            "Origin": auth_origin,
            "Cookie": cookie_hdr,
            "X-CSRF-Token": cookies["tessera_csrf"],
        },
        body=form,
        follow_redirects=False,
    )
    assert st in (302, 303), f"oauth/authorize expected redirect, got {st}: {body}"
    loc = hdrs.get("Location") or hdrs.get("location")
    auth_code = urllib.parse.parse_qs(urllib.parse.urlparse(loc).query)["code"][0]

    token_form = urllib.parse.urlencode(
        {
            "grant_type": "authorization_code",
            "code": auth_code,
            "client_id": client_id,
            "redirect_uri": redirect_uri,
            "code_verifier": verifier,
        }
    )
    st, _, body, _ = req_raw(
        "POST",
        f"{HTTP_BASE}/oauth/token",
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        body=token_form,
    )
    assert st == 200, f"oauth/token failed: {st} {body}"
    token_data = json.loads(body.decode("utf-8"))
    assert token_data.get("id_token"), f"oauth/token missing id_token: {token_data}"
    return sub, token_data["access_token"], token_data["id_token"]


def read_sse_events(url, headers=None, method="GET", body=None, stop_on_event=None, max_events=50, timeout=20):
    parsed = urllib.parse.urlparse(url)
    conn = http.client.HTTPConnection(parsed.hostname, parsed.port or 80, timeout=timeout)
    path = parsed.path + (f"?{parsed.query}" if parsed.query else "")
    hdrs = dict(headers or {})
    data = None
    if body is not None:
        data = json.dumps(body).encode("utf-8") if isinstance(body, (dict, list)) else body.encode("utf-8")
        hdrs.setdefault("Content-Type", "application/json")
    conn.request(method, path, body=data, headers=hdrs)
    resp = conn.getresponse()
    resp_headers = {k.lower(): v for k, v in resp.getheaders()}
    if resp.status >= 400:
        err_body = resp.read().decode("utf-8", errors="replace")
        conn.close()
        return resp.status, resp_headers, [], err_body

    events = []
    cur_event = None
    cur_id = None
    cur_data = []
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline and len(events) < max_events:
        raw_line = resp.fp.readline()
        if not raw_line:
            break
        line = raw_line.decode("utf-8", errors="replace").rstrip("\r\n")
        if line == "":
            if cur_event is not None or cur_data or cur_id is not None:
                ev = {"event": cur_event or "message", "id": cur_id, "data": "\n".join(cur_data)}
                events.append(ev)
                cur_event, cur_id, cur_data = None, None, []
                if stop_on_event and ev["event"] == stop_on_event:
                    break
                if stop_on_event == "__jsonrpc_result__" and ev["data"]:
                    try:
                        parsed_data = json.loads(ev["data"])
                        if "result" in parsed_data or "error" in parsed_data:
                            break
                    except json.JSONDecodeError:
                        pass
            continue
        if line.startswith(":"):
            continue
        if line.startswith("event:"):
            cur_event = line[6:].strip()
        elif line.startswith("id:"):
            cur_id = line[3:].strip()
        elif line.startswith("data:"):
            cur_data.append(line[5:].lstrip(" "))
    conn.close()
    return resp.status, resp_headers, events, ""


def main():
    parser = argparse.ArgumentParser(description="Smoke-test Tessera split binaries against local Docker services.")
    parser.add_argument(
        "--log-dir",
        default=os.environ.get("SMOKE_LOG_DIR", str(ROOT / ".local" / "logs")),
        help="Directory for per-service stderr logs (default: .local/logs)",
    )
    parser.add_argument(
        "--stream-logs",
        action="store_true",
        default=os.environ.get("SMOKE_STREAM_LOGS", "").strip() in ("1", "true", "yes"),
        help="Stream prefixed service stderr lines live",
    )
    args = parser.parse_args()
    log_dir = Path(args.log_dir)
    log_dir.mkdir(parents=True, exist_ok=True)
    for svc in ("http", "worker", "mcp"):
        (log_dir / f"{svc}.log").write_text("", encoding="utf-8")
    print(f"Service logs: {log_dir}/{{http,worker,mcp}}.log", flush=True)

    assert AUTH_CONFIG_FILE.exists(), f"missing {AUTH_CONFIG_FILE}; run docker compose up -d --wait && scripts/local/setup.sh first"

    procs = {"http": None, "worker": None, "mcp": None}
    tees = {"http": None, "worker": None, "mcp": None}

    def launch(name, spawner):
        proc = spawner()
        procs[name] = proc
        tees[name] = start_stderr_tee(name, proc, log_dir, args.stream_logs)

    try:
        print("1. Spawning tessera-http, tessera-worker, and tessera-mcp-server with strict secret isolation...", flush=True)
        launch("http", spawn_http)
        launch("worker", spawn_worker)
        wait_ready(f"{HTTP_BASE}/readyz")
        wait_ready(f"{WORKER_HEALTH_BASE}/readyz")
        launch("mcp", spawn_mcp)
        wait_ready(f"{MCP_BASE}/readyz")
        for url in [f"{HTTP_BASE}/healthz", f"{WORKER_HEALTH_BASE}/healthz", f"{MCP_BASE}/healthz"]:
            st, _, _, _ = req_raw("GET", url)
            assert st == 200, f"{url} returned {st}"
        print("   PASS: all 3 separated binaries healthy with isolated env boundaries", flush=True)

        print("2. Minting real OAuth 2.1 + OIDC tokens via Mailpit OTP + PKCE for Alice and Bob...", flush=True)
        run_tag = uuid.uuid4().hex[:8]
        alice_sub, alice_token, alice_id_token = mint_oauth_token(f"alice-{run_tag}@example.com")
        bob_sub, bob_token, bob_id_token = mint_oauth_token(f"bob-{run_tag}@example.com")
        assert alice_sub != bob_sub
        alice_hdrs = {"Authorization": f"Bearer {alice_token}", "X-Id-Token": alice_id_token}
        bob_hdrs = {"Authorization": f"Bearer {bob_token}", "X-Id-Token": bob_id_token}
        print(f"   PASS: issued access + id JWTs (alice={alice_sub[:8]}..., bob={bob_sub[:8]}...)", flush=True)

        print("3. Testing OAuth/OIDC-protected inbound MCP Streamable HTTP server discovery + init...", flush=True)
        st, hdrs, _, _ = req_raw("POST", f"{MCP_BASE}/mcp", body={"jsonrpc": "2.0", "id": 1, "method": "initialize"})
        assert st == 401
        www_auth = hdrs.get("WWW-Authenticate") or hdrs.get("www-authenticate") or ""
        assert "resource_metadata=" in www_auth and "/.well-known/oauth-protected-resource" in www_auth

        st, _, prm_body, _ = req_raw("GET", f"{MCP_BASE}/.well-known/oauth-protected-resource")
        assert st == 200
        prm = json.loads(prm_body.decode("utf-8"))
        assert prm["resource"] == MCP_BASE and HTTP_BASE in prm["authorization_servers"]

        st, _, _, _ = req_raw(
            "POST",
            f"{MCP_BASE}/mcp",
            headers={**alice_hdrs, "Origin": "https://evil.example"},
            body={"jsonrpc": "2.0", "id": 1, "method": "initialize"},
        )
        assert st == 403

        st, _, _, _ = req_raw("GET", f"{MCP_BASE}/v1/events", headers={"Authorization": f"Bearer {alice_token}"})
        assert st == 401, f"expected 401 when X-Id-Token is missing, got {st}"

        st, hdrs, init_body, _ = req_raw(
            "POST",
            f"{MCP_BASE}/mcp",
            headers={
                **alice_hdrs,
                "Origin": MCP_BASE,
                "Accept": "application/json, text/event-stream",
            },
            body={
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {"protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": {"name": "smoke", "version": "1"}},
            },
        )
        assert st == 200, f"MCP initialize failed: {st} {init_body}"
        mcp_sid = hdrs.get("Mcp-Session-Id") or hdrs.get("mcp-session-id")
        assert mcp_sid

        st, _, tl_body, _ = req_raw(
            "POST",
            f"{MCP_BASE}/mcp",
            headers={**alice_hdrs, "Origin": MCP_BASE, "Mcp-Session-Id": mcp_sid},
            body={"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
        )
        assert st == 200
        tool_names = {t["name"] for t in json.loads(tl_body.decode("utf-8"))["result"]["tools"]}
        assert {"send_prompt", "steer_generation", "list_tasks"}.issubset(tool_names), f"unexpected tools: {tool_names}"
        assert "create_agent" not in tool_names and "send_message" not in tool_names and "steer_message" not in tool_names
        print(f"   PASS: MCP 401 discovery, missing X-Id-Token 401, Origin guard, tools={sorted(tool_names)}", flush=True)

        def mcp_send_prompt_async(gen_id, prompt_text):
            return req_raw(
                "POST",
                f"{MCP_BASE}/mcp",
                headers={**alice_hdrs, "Origin": MCP_BASE, "Mcp-Session-Id": mcp_sid},
                body={
                    "jsonrpc": "2.0",
                    "id": 10,
                    "method": "tools/call",
                    "params": {
                        "name": "send_prompt",
                        "arguments": {
                            "generationId": gen_id,
                            "prompt": prompt_text,
                            "waitForReply": False,
                        },
                    },
                },
            )

        print("4. Testing MCP send_prompt idempotency + canonical GET /v1/events SSE + replay...", flush=True)
        gen_id = str(uuid.uuid4())
        st1, _, b1, _ = mcp_send_prompt_async(gen_id, "Reply with exactly: stream-proof-alpha")
        assert st1 == 200, f"send_prompt failed: {st1} {b1}"
        r1 = json.loads(b1.decode("utf-8"))["result"]["structuredContent"]
        assert r1["duplicate"] is False and r1["generationId"] == gen_id, f"unexpected result: {r1}"

        st2, _, b2, _ = mcp_send_prompt_async(gen_id, "Reply with exactly: stream-proof-alpha")
        assert st2 == 200, f"duplicate send_prompt failed: {st2} {b2}"
        r2 = json.loads(b2.decode("utf-8"))["result"]["structuredContent"]
        assert r2["duplicate"] is True and r2["generationId"] == gen_id, f"expected duplicate=True, got {r2}"

        sse_status, _, events, err = read_sse_events(
            f"{MCP_BASE}/v1/events",
            headers={**alice_hdrs, "Last-Event-ID": "0-0"},
            stop_on_event="reply",
            timeout=25,
        )
        assert sse_status == 200, f"GET /v1/events failed: {sse_status} {err}"
        deltas = [e for e in events if e["event"] == "delta"]
        replies = [e for e in events if e["event"] == "reply"]
        assert len(replies) == 1, f"expected 1 reply event, got {events}"
        reply_ev = replies[0]
        assert reply_ev["id"] and "-" in reply_ev["id"]
        reply_json = json.loads(reply_ev["data"])
        assert reply_json.get("generationId") == gen_id
        assert reply_json.get("outcome") == "delivered" and reply_json.get("replyText", "").strip(), f"unexpected reply: {reply_json}"
        print(f"   PASS: canonical GET /v1/events deltas={len(deltas)}, durable reply id={reply_ev['id']}", flush=True)

        st_r, _, replay_evs, _ = read_sse_events(
            f"{MCP_BASE}/v1/events",
            headers={**alice_hdrs, "Last-Event-ID": "0-0"},
            stop_on_event="reply",
            timeout=10,
        )
        assert st_r == 200 and any(e["event"] == "reply" and e["id"] == reply_ev["id"] for e in replay_evs)
        print("   PASS: Last-Event-ID durable replay succeeded on GET /v1/events", flush=True)

        print("5. Testing MCP streaming send_prompt + list_tasks + GET /mcp replay...", flush=True)
        stream_gen_id = str(uuid.uuid4())
        m_st, _, m_evs, m_err = read_sse_events(
            f"{MCP_BASE}/mcp",
            method="POST",
            headers={
                **alice_hdrs,
                "Origin": MCP_BASE,
                "Mcp-Session-Id": mcp_sid,
                "Accept": "application/json, text/event-stream",
            },
            body={
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "send_prompt",
                    "arguments": {
                        "generationId": stream_gen_id,
                        "prompt": "Reply with exactly: mcp-stream-gamma",
                    },
                },
            },
            stop_on_event="__jsonrpc_result__",
            timeout=25,
        )
        assert m_st == 200, f"MCP send_prompt failed: {m_st} {m_err}"
        notifications = [e for e in m_evs if "notifications/progress" in e["data"]]
        final_rpc = [e for e in m_evs if '"id":3' in e["data"] or '"id": 3' in e["data"]]
        assert len(notifications) >= 1, f"expected >=1 MCP streaming notification, got {m_evs}"
        final_rpc_json = json.loads(final_rpc[0]["data"])
        sc = final_rpc_json.get("result", {}).get("structuredContent", {})
        assert len(final_rpc) == 1 and sc.get("generationId") == stream_gen_id
        assert sc.get("outcome") == "delivered" and sc.get("replyText", "").strip()

        lt_st, _, lt_body, _ = req_raw(
            "POST",
            f"{MCP_BASE}/mcp",
            headers={**alice_hdrs, "Origin": MCP_BASE, "Mcp-Session-Id": mcp_sid},
            body={"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "list_tasks", "arguments": {}}},
        )
        assert lt_st == 200, f"list_tasks failed: {lt_st} {lt_body}"

        g_st, _, g_evs, _ = read_sse_events(
            f"{MCP_BASE}/mcp",
            headers={**alice_hdrs, "Origin": MCP_BASE, "Mcp-Session-Id": mcp_sid, "Last-Event-ID": "0"},
            max_events=3,
            timeout=5,
        )
        assert g_st == 200 and len(g_evs) >= 1
        print(f"   PASS: MCP {len(notifications)} live notifications, list_tasks OK, GET /mcp replay", flush=True)

        print("6. Testing cross-owner BOLA and token-mismatch rejection on MCP and GET /v1/events...", flush=True)
        st, _, _, _ = req_raw(
            "GET",
            f"{MCP_BASE}/v1/events",
            headers={"Authorization": f"Bearer {bob_token}", "X-Id-Token": alice_id_token},
        )
        assert st in (401, 403), f"mismatched access/id token expected 401/403, got {st}"
        st, _, _, _ = req_raw(
            "POST",
            f"{MCP_BASE}/mcp",
            headers={**bob_hdrs, "Origin": MCP_BASE, "Mcp-Session-Id": mcp_sid},
            body={"jsonrpc": "2.0", "id": 9, "method": "tools/list"},
        )
        assert st == 403, f"BOLA MCP session expected 403, got {st}"
        st, _, _, _ = req_raw(
            "DELETE",
            f"{MCP_BASE}/mcp",
            headers={**alice_hdrs, "Origin": MCP_BASE, "Mcp-Session-Id": mcp_sid},
        )
        assert st == 204
        print("   PASS: token mismatch and cross-owner BOLA rejected; DELETE /mcp -> 204", flush=True)

        print("7. Testing independent tessera-worker and tessera-http restarts...", flush=True)
        st, hdrs, _, _ = req_raw(
            "POST",
            f"{MCP_BASE}/mcp",
            headers={**alice_hdrs, "Origin": MCP_BASE, "Accept": "application/json, text/event-stream"},
            body={
                "jsonrpc": "2.0",
                "id": 20,
                "method": "initialize",
                "params": {"protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": {"name": "smoke", "version": "1"}},
            },
        )
        assert st == 200
        mcp_sid2 = hdrs.get("Mcp-Session-Id") or hdrs.get("mcp-session-id")
        assert mcp_sid2

        stop_proc(procs["worker"])
        finish_stderr_tee(tees["worker"])
        launch("worker", spawn_worker)
        wait_ready(f"{WORKER_HEALTH_BASE}/readyz")
        r_st, _, r_evs, r_err = read_sse_events(
            f"{MCP_BASE}/mcp",
            method="POST",
            headers={**alice_hdrs, "Origin": MCP_BASE, "Mcp-Session-Id": mcp_sid2, "Accept": "application/json, text/event-stream"},
            body={
                "jsonrpc": "2.0",
                "id": 21,
                "method": "tools/call",
                "params": {"name": "send_prompt", "arguments": {"generationId": str(uuid.uuid4()), "prompt": "Reply with one word: ok"}},
            },
            stop_on_event="__jsonrpc_result__",
            timeout=45,
        )
        assert r_st == 200 and any('"outcome":"delivered"' in e["data"].replace(" ", "") for e in r_evs), f"post-worker-restart failed: {r_st} {r_evs} {r_err}"

        stop_proc(procs["http"])
        finish_stderr_tee(tees["http"])
        launch("http", spawn_http)
        wait_ready(f"{HTTP_BASE}/readyz")
        st_r2, _, replay2, _ = read_sse_events(
            f"{MCP_BASE}/v1/events",
            headers={**alice_hdrs, "Last-Event-ID": "0-0"},
            stop_on_event="reply",
            timeout=10,
        )
        assert st_r2 == 200 and any(e["event"] == "reply" and e["id"] == reply_ev["id"] for e in replay2)
        r2_st, _, r2_evs, _ = read_sse_events(
            f"{MCP_BASE}/mcp",
            method="POST",
            headers={**alice_hdrs, "Origin": MCP_BASE, "Mcp-Session-Id": mcp_sid2, "Accept": "application/json, text/event-stream"},
            body={
                "jsonrpc": "2.0",
                "id": 22,
                "method": "tools/call",
                "params": {"name": "send_prompt", "arguments": {"generationId": str(uuid.uuid4()), "prompt": "Reply with one word: ok"}},
            },
            stop_on_event="__jsonrpc_result__",
            timeout=25,
        )
        assert r2_st == 200 and any('"outcome":"delivered"' in e["data"].replace(" ", "") for e in r2_evs)
        print("   PASS: independent worker & HTTP restarts preserved keys, durable streams, and live streaming", flush=True)

        print(f"\nALL LOCAL STACK E2E PROOFS PASSED! Logs saved in {log_dir}", flush=True)
    except Exception:
        for name, proc in procs.items():
            if proc is not None:
                stop_proc(proc)
                err_out = finish_stderr_tee(tees[name])
                if err_out:
                    print(f"\n--- {name} stderr ---\n{err_out[-2500:]}", file=sys.stderr, flush=True)
        raise
    finally:
        for name, proc in procs.items():
            if proc is not None:
                stop_proc(proc)
                finish_stderr_tee(tees[name])


if __name__ == "__main__":
    main()
