# =====================================================================
#  F&O futures OI buildup alerts  -  for Dhan Cloud (DISPLAY / ALERT ONLY)
#  This script NEVER places an order. It only reads prices and sends alerts.
#
#  Every minute, 1 request to Dhan /marketfeed/quote fetches the price and OI
#  of the front-month futures of all ~218 F&O stocks. It then classifies:
#    LB = Long buildup     price UP   + OI UP   (fresh buying)
#    SB = Short buildup    price DOWN + OI UP   (fresh selling)
#    SC = Short covering   price UP   + OI DOWN
#    LU = Long unwinding   price DOWN + OI DOWN
#  It prints an alert (and sends it on Telegram, if set) when price and OI
#  both move past the limits below. A 30-minute summary is sent too.
#
#  Dhan Cloud rules followed: nothing saved to disk, no environment or
#  filesystem calls, no ports, no shell, logs via print(), credentials via
#  the Dhan Cloud variables, and the loop always sleeps.
#  The quote API limit (1 request/sec) is per account; this script uses only
#  1 request/minute, so the bot and the PC tracker are not affected.
# =====================================================================
import csv
import io
import time
from datetime import datetime, timedelta, timezone

import requests

# ---- credentials (Dhan Cloud fills these in automatically) ----
CLIENT_ID = "{{CLIENT_ID}}"
ACCESS_TOKEN = "{{ACCESS_TOKEN}}"
# ---- Telegram (optional): add these 2 Strategy Variables in the Env Variables tab ----
TELEGRAM_BOT_TOKEN = "{{TELEGRAM_BOT_TOKEN}}"
TELEGRAM_CHAT_ID = "{{TELEGRAM_CHAT_ID}}"

# ---- settings ----
PRICE_PCT = 1.0          # alert: price move vs previous close, at least this % (either side)
OI_PCT = 5.0             # alert: OI change since the open, at least this % (either side)
OI_STEP = 5.0            # alert again for the same stock when OI moves a further 5%
CYCLE_SEC = 60           # one quote request per minute
SUMMARY_MIN = 30         # summary every 30 minutes
MARKET_OPEN = (9, 15)
MARKET_CLOSE = (15, 30)
MAX_CYCLES = 0           # 0 = run until the close (used only for local testing)
IGNORE_MARKET_HOURS = False

API = "https://api.dhan.co/v2"
MASTER_URL = "https://images.dhan.co/api-data/api-scrip-master-detailed.csv"
IST = timezone(timedelta(hours=5, minutes=30))


def now_ist():
    return datetime.now(IST)


def log(msg):
    print(f"[{now_ist():%H:%M:%S}] {msg}", flush=True)


def set_up(val):
    """A {{ }} variable that Dhan Cloud did not replace is treated as not set."""
    return bool(val) and not val.startswith("{{")


# ---------------- instruments ----------------
def load_front_futures(today=None):
    """{security_id: {"symbol", "expiry", "lot"}} - nearest stock-futures expiry per stock."""
    today = today or now_ist().strftime("%Y-%m-%d")
    r = requests.get(MASTER_URL, timeout=120)
    r.raise_for_status()
    best = {}
    for row in csv.DictReader(io.StringIO(r.content.decode("utf-8", "replace"))):
        if row.get("EXCH_ID") != "NSE" or row.get("INSTRUMENT") != "FUTSTK":
            continue
        exp = (row.get("SM_EXPIRY_DATE") or "")[:10]
        sym = row.get("UNDERLYING_SYMBOL") or ""
        if not sym or exp < today:
            continue
        cur = best.get(sym)
        if cur is None or exp < cur["expiry"]:
            try:
                lot = int(float(row.get("LOT_SIZE") or 0))
            except ValueError:
                lot = 0
            best[sym] = {"sid": row["SECURITY_ID"], "symbol": sym, "expiry": exp, "lot": lot}
    return {v["sid"]: v for v in best.values()}


# ---------------- Dhan quote ----------------
class AuthError(Exception):
    pass


def quote(sids):
    """Full market quote for NSE_FNO security ids (max 1000 per request)."""
    out = {}
    head = {"access-token": ACCESS_TOKEN, "client-id": CLIENT_ID,
            "Content-Type": "application/json", "Accept": "application/json"}
    ids = [int(s) for s in sids]
    for i in range(0, len(ids), 1000):
        r = requests.post(API + "/marketfeed/quote", json={"NSE_FNO": ids[i:i + 1000]}, headers=head, timeout=20)
        if r.status_code in (401, 403) or "DH-901" in r.text[:300]:
            raise AuthError(f"HTTP {r.status_code}: {r.text[:150]}")
        if r.status_code != 200:
            raise RuntimeError(f"HTTP {r.status_code}: {r.text[:150]}")
        for sid, v in ((r.json().get("data") or {}).get("NSE_FNO") or {}).items():
            out[str(sid)] = v
        if i + 1000 < len(ids):
            time.sleep(1.2)
    return out


# ---------------- signals ----------------
def label(price_pct, oi_pct):
    if price_pct >= 0 and oi_pct >= 0:
        return "LB"
    if price_pct < 0 and oi_pct >= 0:
        return "SB"
    if price_pct >= 0:
        return "SC"
    return "LU"


NAMES = {"LB": "Long buildup", "SB": "Short buildup", "SC": "Short covering", "LU": "Long unwinding"}


def rows_from(q, meta, base_oi):
    """Per stock: price %, OI % since the open, label. Sets the OI baseline on first sight."""
    rows = []
    for sid, v in q.items():
        m = meta.get(sid)
        if not m:
            continue
        ltp, oi = v.get("last_price"), v.get("oi")
        prev = (v.get("ohlc") or {}).get("close")
        if not ltp or not prev or oi is None:
            continue
        if sid not in base_oi and oi:
            base_oi[sid] = oi
        b = base_oi.get(sid)
        if not b:
            continue
        p = (ltp - prev) / prev * 100
        o = (oi - b) / b * 100
        rows.append({"sid": sid, "symbol": m["symbol"], "ltp": ltp, "price_pct": round(p, 2), "oi": oi,
                     "oi_pct": round(o, 2), "label": label(p, o), "vwap": v.get("average_price")})
    return rows


def new_alerts(rows, sent):
    """Rows that crossed the limits and were not alerted at this label/level yet. Updates `sent`."""
    out = []
    for r in rows:
        if abs(r["price_pct"]) < PRICE_PCT or abs(r["oi_pct"]) < OI_PCT:
            continue
        level = int(abs(r["oi_pct"]) // OI_STEP)
        prev = sent.get(r["symbol"])
        if prev and prev[0] == r["label"] and prev[1] >= level:
            continue                              # same buildup, OI has not moved a further step
        sent[r["symbol"]] = (r["label"], level)
        out.append(r)
    return out


def fmt_row(r):
    arrow = "▲" if r["price_pct"] >= 0 else "▼"
    return (f"{r['symbol']} FUT {r['label']} ({NAMES[r['label']]}) · {r['ltp']} {arrow}{r['price_pct']:+.2f}% · "
            f"OI {r['oi_pct']:+.1f}%" + (f" · VWAP {r['vwap']}" if r.get("vwap") else ""))


def summary(rows, n=5):
    lb = sorted([r for r in rows if r["label"] == "LB"], key=lambda r: -r["oi_pct"])[:n]
    sb = sorted([r for r in rows if r["label"] == "SB"], key=lambda r: -r["oi_pct"])[:n]
    up = sum(1 for r in rows if r["price_pct"] > 0)
    lines = [f"📊 F&O futures {now_ist():%H:%M} · {up} up / {len(rows) - up} down"]
    if lb:
        lines.append("Top Long buildup: " + ", ".join(f"{r['symbol']} {r['price_pct']:+.1f}%/OI {r['oi_pct']:+.1f}%" for r in lb))
    if sb:
        lines.append("Top Short buildup: " + ", ".join(f"{r['symbol']} {r['price_pct']:+.1f}%/OI {r['oi_pct']:+.1f}%" for r in sb))
    return "\n".join(lines)


# ---------------- Telegram ----------------
def notify(text):
    log(text)
    if not (set_up(TELEGRAM_BOT_TOKEN) and set_up(TELEGRAM_CHAT_ID)):
        return
    try:
        requests.post(f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage",
                      json={"chat_id": TELEGRAM_CHAT_ID, "text": text[:4000]}, timeout=15)
    except Exception as e:
        log(f"telegram error: {type(e).__name__}")


# ---------------- main loop ----------------
def in_market(t):
    return IGNORE_MARKET_HOURS or (t.weekday() < 5 and MARKET_OPEN <= (t.hour, t.minute) < MARKET_CLOSE)


def run():
    if not (set_up(CLIENT_ID) and set_up(ACCESS_TOKEN)):
        log("CLIENT_ID / ACCESS_TOKEN not set - check Global Variables in Dhan Cloud")
        return
    log("loading the instrument list ...")
    meta = load_front_futures()
    log(f"{len(meta)} stock futures (front month) loaded")
    base_oi, sent, rows = {}, {}, []
    last_sum, cycles = time.time(), 0
    while True:
        t = now_ist()
        if not in_market(t):
            if t.weekday() >= 5 or (t.hour, t.minute) >= MARKET_CLOSE:
                if rows:
                    notify("Day end\n" + summary(rows))
                log("market closed - stopping")
                break
            if not base_oi:                       # before 09:15: OI = previous day's close
                try:
                    rows_from(quote(meta), meta, base_oi)
                    log(f"OI baseline set before the open for {len(base_oi)} futures")
                except Exception as e:
                    log(f"pre-open quote error: {type(e).__name__}: {e}")
            time.sleep(30)
            continue
        try:
            rows = rows_from(quote(meta), meta, base_oi)
            for r in new_alerts(rows, sent):
                notify("🚨 " + fmt_row(r))
            if time.time() - last_sum >= SUMMARY_MIN * 60:
                last_sum = time.time()
                notify(summary(rows))
            log(f"cycle ok · {len(rows)} futures")
        except AuthError as e:
            log(f"Dhan token rejected ({e}). Re-login in Dhan Cloud refreshes ACCESS_TOKEN. Waiting 5 min.")
            time.sleep(300)
        except Exception as e:
            log(f"error: {type(e).__name__}: {e}")
        cycles += 1
        if MAX_CYCLES and cycles >= MAX_CYCLES:
            break
        time.sleep(CYCLE_SEC)


run()
