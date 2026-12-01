"""'9:15 moves' board: which stock options moved most since the open, and how (95 -> 175 style).

DISPLAY ONLY. Built from Dhan Data APIs on the main account (the Pro plan's own limit, not the
1 call/s market-quote budget and no WebSocket, so the bot is not touched):
  1. /data/marketmovers for OPTSTK: TOP_VOLUME, OI_GAINERS, HIGHEST_OI (Dhan has no option
     PRICE_GAINERS) -> the actively traded strikes with LTP and % change vs previous close
  2. /charts/intraday 1-minute candles for the top movers -> open at 09:15, day high + time,
     day low + time, now, % from the open, % from the low, swings, a small price path
Refreshed every few minutes in market hours (DhanPro pacing, <= 2 calls/s).
"""
import time
from datetime import datetime, timedelta, timezone

IST = timezone(timedelta(hours=5, minutes=30))
SETS = [("TOP_VOLUME", "volume"), ("OI_GAINERS", "OI gainers"), ("HIGHEST_OI", "highest OI")]


def path_stats(c):
    """1-minute candles {timestamp[], open[], high[], low[], close[], volume[]} -> move summary."""
    ts, op, hi, lo, cl = c.get("timestamp") or [], c.get("open") or [], c.get("high") or [], c.get("low") or [], c.get("close") or []
    n = min(len(ts), len(op), len(hi), len(lo), len(cl))
    if not n:
        return None
    day = datetime.fromtimestamp(ts[n - 1], IST).date()
    idx = [i for i in range(n) if datetime.fromtimestamp(ts[i], IST).date() == day]
    if not idx:
        return None
    o = op[idx[0]]
    ih = max(idx, key=lambda i: hi[i])
    il = min(idx, key=lambda i: lo[i])
    now = cl[idx[-1]]
    # swings: direction changes of at least 10% of the open on 5-minute closes
    pts = [cl[i] for i in idx[::5]] + [now]
    sw, last_ext, d = 0, pts[0], 0
    for p in pts[1:]:
        mv = p - last_ext
        if abs(mv) >= 0.1 * o:
            nd = 1 if mv > 0 else -1
            if d and nd != d:
                sw += 1
            d, last_ext = nd, p
        elif (d == 1 and p > last_ext) or (d == -1 and p < last_ext):
            last_ext = p
    t = lambda i: datetime.fromtimestamp(ts[i], IST).strftime("%H:%M")
    pct = lambda a, b: round((a - b) / b * 100, 1) if b else None
    return {"open": round(o, 2), "open_time": t(idx[0]), "high": round(hi[ih], 2), "high_time": t(ih),
            "low": round(lo[il], 2), "low_time": t(il), "now": round(now, 2), "now_time": t(idx[-1]),
            "from_open_pct": pct(now, o), "high_from_open_pct": pct(hi[ih], o), "from_low_pct": pct(now, lo[il]),
            "swings": sw, "path": [round(p, 2) for p in pts][-80:]}


class MoveBoard:
    def __init__(self, pro, top=30, min_premium=2.0):
        self.pro = pro
        self.top = top
        self.min_premium = min_premium      # skip paisa options (0.2 -> 0.85 is +325% but means nothing)
        self.rows = []
        self.last = None
        self.error = None
        self._paths = {}                    # security id -> (time, stats)

    def _movers(self, expiry):
        seen = {}
        for cat, label in SETS:
            body = {"exchangeSegment": "NSE_FNO", "instrument": ["OPTSTK"], "category": cat, "limit": 100, "expiry": expiry}
            d = self.pro._post("moves", "/data/marketmovers", body) or {}
            for m in d.get("data") or []:
                sid = str(m.get("securityId") or "")
                if not sid:
                    continue
                r = seen.setdefault(sid, {"security_id": sid, "symbol": m.get("tradingSymbol") or m.get("displayName"),
                                          "strike": m.get("strikePrice"), "ltp": m.get("ltp"), "chg_pct": m.get("changePercent"),
                                          "oi": m.get("openInterest"), "oi_chg_pct": m.get("openInterestChangePercent"),
                                          "volume": m.get("volume"), "spot": m.get("underlyingLtp"), "lists": []})
                r["lists"].append(label)
        return list(seen.values())

    def _candles(self, sid):
        today = datetime.now(IST).date()
        body = {"securityId": sid, "exchangeSegment": "NSE_FNO", "instrument": "OPTSTK", "interval": "1", "oi": False,
                "fromDate": today.strftime("%Y-%m-%d"), "toDate": (today + timedelta(days=1)).strftime("%Y-%m-%d")}
        d = self.pro._post("moves", "/charts/intraday", body) or {}
        return path_stats(d.get("data", d))

    def refresh(self, expiry, stop=None):
        try:
            rows = self._movers(expiry)
            self.error = None
        except Exception as e:
            self.error = f"{type(e).__name__}: {e}"[:200]
            return 0
        rows = [r for r in rows if r.get("chg_pct") is not None and (r.get("ltp") or 0) >= self.min_premium]
        rows.sort(key=lambda r: -abs(r["chg_pct"]))
        pick = [r for r in rows if r["chg_pct"] > 0][: self.top] + [r for r in rows if r["chg_pct"] < 0][: self.top // 3]
        now = time.time()
        for r in pick:
            if stop and stop():
                break
            sid = r["security_id"]
            cached = self._paths.get(sid)
            if cached and now - cached[0] < 170:
                r.update(cached[1] or {})
                continue
            try:
                st = self._candles(sid)
            except Exception as e:
                self.error = f"candles: {type(e).__name__}: {e}"[:200]
                st = None
            self._paths[sid] = (now, st)
            r.update(st or {})
        for r in rows:
            sym = str(r.get("symbol") or "")
            r["stock"] = sym.split("-")[0]
            r["opt"] = "CE" if sym.endswith("CE") else "PE" if sym.endswith("PE") else ""
        # today's move since the open first (that is the 95 -> 175 question), then vs previous close
        rows.sort(key=lambda r: -(abs(r["from_open_pct"]) if r.get("from_open_pct") is not None else abs(r["chg_pct"]) / 10))
        self.rows = rows[:200]
        self.last = datetime.now(IST).strftime("%H:%M:%S")
        return len(pick)

    def status(self):
        return {"rows": len(self.rows), "last": self.last, "error": self.error}
