#!/usr/bin/env python3
"""Loopback HTTP-to-SMTP mail bridge forwarding Tessera OTP emails to Mailpit."""

import json
import os
import smtplib
from email.message import EmailMessage
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

BIND_HOST = os.environ.get("MAIL_BRIDGE_HOST", "127.0.0.1")
BIND_PORT = int(os.environ.get("MAIL_BRIDGE_PORT", "8026"))
SMTP_HOST = os.environ.get("MAILPIT_SMTP_HOST", "mailpit")
SMTP_PORT = int(os.environ.get("MAILPIT_SMTP_PORT", "1025"))
AUTH_CONFIG_PATH = Path(os.environ.get("AUTH_CONFIG_FILE", "/bootstrap/auth-config.json"))


def load_mail_token() -> str:
    env_token = os.environ.get("MAIL_TOKEN", "").strip()
    if env_token:
        return env_token
    data = json.loads(AUTH_CONFIG_PATH.read_text(encoding="utf-8"))
    return data["mailToken"]


class MailBridgeHandler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        print(f"[mail-bridge] {fmt % args}", flush=True)

    def do_GET(self):
        if self.path == "/healthz":
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.end_headers()
            self.wfile.write(b"ok")
            return
        self.send_response(404)
        self.end_headers()

    def do_POST(self):
        if self.path != "/send":
            self.send_response(404)
            self.end_headers()
            return

        expected = f"Bearer {load_mail_token()}"
        if self.headers.get("Authorization", "") != expected:
            self.send_response(401)
            self.end_headers()
            self.wfile.write(b"unauthorized")
            return

        length = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(length).decode("utf-8"))

        msg = EmailMessage()
        msg["From"] = "noreply@tessera.local"
        msg["To"] = body["to"]
        msg["Subject"] = body.get("subject", "Your Tessera verification code")
        msg["X-Tessera-Otp-Code"] = str(body.get("code", ""))
        msg.set_content(body.get("text", f"Code: {body.get('code', '')}"))

        with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=10) as smtp:
            smtp.send_message(msg)

        self.send_response(202)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(b'{"accepted":true}')


if __name__ == "__main__":
    server = ThreadingHTTPServer((BIND_HOST, BIND_PORT), MailBridgeHandler)
    print(f"[mail-bridge] listening on {BIND_HOST}:{BIND_PORT} -> smtp://{SMTP_HOST}:{SMTP_PORT}", flush=True)
    server.serve_forever()
