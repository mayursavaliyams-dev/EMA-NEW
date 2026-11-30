"""One-time Feeder login for the tracker's news feed (run on the PC that runs main.py).

    python tools/feeder_login.py

Opens your browser at feeder.co; you log in and press Approve. The script receives the code on
http://127.0.0.1:8765/callback, swaps it for an access + refresh token (OAuth 2.0 with PKCE,
standard MCP authorization) and saves them to antigravity-py/feeder.json (git-ignored).
The tracker refreshes the token by itself afterwards. Nothing secret is printed.
Read-only use: the tracker only calls Feeder's get_posts tool.
"""
import os
import sys
import json
import time
import base64
import hashlib
import secrets
import threading
import webbrowser
import urllib.parse
from http.server import BaseHTTPRequestHandler, HTTPServer

import httpx

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(BASE, "feeder.json")
ISSUER = "https://feeder.co"
RESOURCE = "https://feeder.co/mcp"
PORT = 8765
REDIRECT = f"http://127.0.0.1:{PORT}/callback"


def main():
    meta = httpx.get(ISSUER + "/.well-known/oauth-authorization-server", timeout=20).json()
    reg = httpx.post(meta["registration_endpoint"], timeout=20, json={
        "client_name": "Antigravity stock-options tracker", "redirect_uris": [REDIRECT],
        "grant_types": ["authorization_code", "refresh_token"], "response_types": ["code"],
        "token_endpoint_auth_method": "none", "scope": "mcp"}).json()
    client_id = reg["client_id"]
    verifier = secrets.token_urlsafe(64)
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
    state = secrets.token_urlsafe(16)
    url = meta["authorization_endpoint"] + "?" + urllib.parse.urlencode({
        "response_type": "code", "client_id": client_id, "redirect_uri": REDIRECT, "scope": "mcp",
        "state": state, "code_challenge": challenge, "code_challenge_method": "S256", "resource": RESOURCE})

    box = {}

    class H(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def do_GET(self):
            q = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            if q.get("state", [""])[0] == state and q.get("code"):
                box["code"] = q["code"][0]
                msg = "Feeder connected. You can close this tab."
            else:
                box["error"] = q.get("error", ["unknown"])[0]
                msg = "Feeder login failed: " + box["error"]
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.end_headers()
            self.wfile.write(msg.encode())

    srv = HTTPServer(("127.0.0.1", PORT), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    print("Opening your browser for Feeder login. If it does not open, paste this address:\n" + url)
    webbrowser.open(url)
    t0 = time.time()
    while "code" not in box and "error" not in box and time.time() - t0 < 300:
        time.sleep(0.5)
    srv.shutdown()
    if "code" not in box:
        sys.exit("No approval received: " + box.get("error", "timed out after 5 minutes"))
    tok = httpx.post(meta["token_endpoint"], timeout=20, data={
        "grant_type": "authorization_code", "code": box["code"], "redirect_uri": REDIRECT,
        "client_id": client_id, "code_verifier": verifier, "resource": RESOURCE}).json()
    if "access_token" not in tok:
        sys.exit("Token exchange failed: " + str({k: v for k, v in tok.items() if "token" not in k})[:200])
    out = {"access_token": tok["access_token"], "refresh_token": tok.get("refresh_token"), "client_id": client_id,
           "token_url": meta["token_endpoint"],
           "expires_at": time.time() + float(tok["expires_in"]) if tok.get("expires_in") else None}
    tmp = OUT + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(out, f)
    os.replace(tmp, OUT)
    exp = time.strftime("%Y-%m-%d", time.localtime(out["expires_at"])) if out["expires_at"] else "unknown"
    print(f"Saved {OUT} (token valid until {exp}; refresh token: {'yes' if out['refresh_token'] else 'no'}).")
    print("Restart main.py (or wait a minute) — the tracker starts reading Feeder news.")


if __name__ == "__main__":
    main()
