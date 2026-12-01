"""Daily token for the tracker's OWN Dhan account (the second account; never the bot's).

    python tools/dhan2_login.py setup     # once: asks client id, PIN, TOTP secret (typed on this PC)
    python tools/dhan2_login.py           # refresh: new token when the current one has < 3 h left

Login = the same call the bot uses: POST https://auth.dhan.co/app/generateAccessToken
?dhanClientId=&pin=&totp=  (TOTP must be enabled on the account). The reply is a ~24 h token,
saved to dhan_tracker.json {client_id, access_token}. Login details stay in dhan_tracker_login.json
next to it (both git-ignored). Nothing secret is printed or logged. Refuses the bot's account.
"""
import base64
import datetime
import getpass
import hashlib
import hmac
import json
import os
import struct
import sys
import time

import httpx

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))      # antigravity-py
TOKEN_FILE = os.path.join(HERE, "dhan_tracker.json")
LOGIN_FILE = os.path.join(HERE, "dhan_tracker_login.json")
MAIN_FILE = os.path.join(HERE, "dhan.json")                              # the bot's account
LOG = os.path.join(HERE, "data", "dhan2_refresh.log")
AUTH = "https://auth.dhan.co/app/generateAccessToken"
PROFILE = "https://api.dhan.co/v2/profile"
IST = datetime.timezone(datetime.timedelta(hours=5, minutes=30))


def totp(secret, at=None, step=30, digits=6):
    key = base64.b32decode(secret.replace(" ", "").upper() + "=" * (-len(secret.replace(" ", "")) % 8))
    counter = int((at or time.time()) // step)
    h = hmac.new(key, struct.pack(">Q", counter), hashlib.sha1).digest()
    o = h[-1] & 0x0F
    code = (struct.unpack(">I", h[o:o + 4])[0] & 0x7FFFFFFF) % 10 ** digits
    return str(code).zfill(digits)


def jwt_exp(tok):
    try:
        p = tok.split(".")[1]
        return json.loads(base64.urlsafe_b64decode(p + "=" * (-len(p) % 4))).get("exp")
    except Exception:
        return None


def read(path):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {}


def write(path, data):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f)
    os.replace(tmp, path)


def log(msg):
    os.makedirs(os.path.dirname(LOG), exist_ok=True)
    line = f"{datetime.datetime.now(IST):%Y-%m-%d %H:%M:%S} IST  {msg}"
    with open(LOG, "a", encoding="utf-8") as f:
        f.write(line + "\n")
    print(line)


def mint(client_id, pin, secret, http=None):
    """New token from Dhan, or raise with Dhan's reason (never the PIN / secret)."""
    http = http or httpx.Client(timeout=30)
    left = 30 - int(time.time()) % 30
    if left <= 2:                                     # a code about to expire can die in flight
        time.sleep(left + 1)
    r = http.post(AUTH, params={"dhanClientId": client_id, "pin": pin, "totp": totp(secret)},
                  headers={"Accept": "application/json"})
    try:
        j = r.json()
    except ValueError:
        j = {}
    tok = j.get("accessToken") or j.get("access_token") or (j.get("data") or {}).get("accessToken")
    if not tok:                                       # Dhan answers 200 even when it refuses: the body decides
        raise RuntimeError(f"Dhan refused the login (HTTP {r.status_code}): "
                           f"{(j.get('message') or j.get('errorMessage') or r.text)[:120]}")
    return tok


def profile(tok, http=None):
    http = http or httpx.Client(timeout=30)
    r = http.get(PROFILE, headers={"access-token": tok, "Accept": "application/json"})
    return r.json() if r.status_code == 200 else {}


def fmt_exp(exp):
    return datetime.datetime.fromtimestamp(exp, IST).strftime("%d-%m %H:%M IST") if exp else "unknown"


def refresh(force=False):
    login = read(LOGIN_FILE)
    if not (login.get("client_id") and login.get("pin") and login.get("totp_secret")):
        log("not set up: run DHAN2_SETUP.bat once")
        return 2
    cur = read(TOKEN_FILE)
    exp = jwt_exp(cur.get("access_token") or "")
    if not force and exp and exp - time.time() > 3 * 3600:
        log(f"unchanged: token valid till {fmt_exp(exp)}")
        return 0
    try:
        tok = mint(login["client_id"], login["pin"], login["totp_secret"])
    except Exception as e:
        log(f"error: {e}")
        return 1
    write(TOKEN_FILE, {"client_id": str(login["client_id"]), "access_token": tok})
    log(f"updated: new token valid till {fmt_exp(jwt_exp(tok))}")
    return 0


def setup():
    print("\n  Tracker nu BIJU Dhan account (bot nu nahi). TOTP Dhan ma chalu hovu joie.\n")
    cid = input("  Bija account no Client ID: ").strip()
    main = str(read(MAIN_FILE).get("client_id") or "")
    if not cid.isdigit():
        print("  [X] Client ID fakt aankda hoy chhe."); return 1
    if cid == main:
        print("  [X] Aa to bot nu account chhe. Bijo Client ID naakho."); return 1
    pin = getpass.getpass("  Dhan PIN (screen par nahi dekhay): ").strip()
    secret = getpass.getpass("  TOTP secret (authenticator setup vakhte malelo code, screen par nahi dekhay): ").strip()
    try:
        totp(secret)
    except Exception:
        print("  [X] TOTP secret barabar nathi."); return 1
    try:
        tok = mint(cid, pin, secret)
    except Exception as e:
        print(f"  [X] {e}"); return 1
    write(LOGIN_FILE, {"client_id": cid, "pin": pin, "totp_secret": secret})
    write(TOKEN_FILE, {"client_id": cid, "access_token": tok})
    p = profile(tok)
    plan = p.get("dataPlan") or p.get("dataplan") or "?"
    valid = p.get("dataValidity") or p.get("datavalidity") or "?"
    print(f"\n  [OK] Login thai gayu: account ...{cid[-4:]}, token {fmt_exp(jwt_exp(tok))} sudhi.")
    print(f"       Data plan: {plan} (validity {valid}).")
    log(f"setup: account ...{cid[-4:]}, token valid till {fmt_exp(jwt_exp(tok))}, data plan {plan}")
    return 0


if __name__ == "__main__":
    a = sys.argv[1:] or ["refresh"]
    sys.exit(setup() if a[0] == "setup" else refresh(force="--force" in a))
