"""Morning findings for the F&O stocks, built at 05:00 IST (and again at 08:45). DISPLAY ONLY.

Three lists, then one ranked watchlist:
  1. orders   - order / contract wins (and deals, results) since the last market close
  2. oi_entry - 5-day OI build-up that looks like a big player entering: futures OI +15% or option
                OI +40% over 5 sessions with OI rising 3+ days in a row; "UNEXPLAINED" when no news
                for the stock was seen in those 5 days (the entry came before any news)
  3. news     - every F&O headline since the last close (Feeder, Dhan, NSE results), per stock
  watchlist  - per stock: news score + OI score (+ bonus when both point the same way), highest first

Sources already in the tracker: Feeder (filtered F&O news), Dhan Pro news, NSE XBRL results,
NSE bhavcopy history (multi-day OI per stock and per strike). Saved to data/premarket/<date>.json.
"""
import json
import os
from datetime import datetime, timedelta, timezone

IST = timezone(timedelta(hours=5, minutes=30))
NEWS_W = {"order": 3, "results": 3, "deal": 2, "broker": 2, "fda": 2, "rating": 1, "corp": 1,
          "mgmt": 1, "legal": 2, "flows": 1, "policy": 1, "price": 1, "other": 0.5}


def last_close(now):
    """15:30 IST of the previous weekday (holidays are not known here)."""
    d = now.astimezone(IST)
    if (d.hour, d.minute) >= (15, 30) and d.weekday() < 5:
        day = d.date()
    else:
        day = d.date() - timedelta(days=1)
        while day.weekday() >= 5:
            day -= timedelta(days=1)
    return datetime(day.year, day.month, day.day, 15, 30, tzinfo=IST)


def _news(tr, since):
    """F&O headlines since `since` from every news source the tracker has: [{symbol, ...}]."""
    out, seen = [], set()
    try:
        names = set(tr.feeder_names() or {})
    except Exception:
        names = set()

    def add(sym, ts, title, cat, sent, source, url):
        k = (sym, (title or "")[:70].lower())
        if not sym or k in seen or (names and sym not in names):
            return
        seen.add(k)
        out.append({"symbol": sym, "ts": ts, "time": datetime.fromtimestamp(ts, IST).strftime("%d-%m %H:%M"),
                    "title": title, "category": cat or "other", "sent": sent or 0, "source": source, "url": url or ""})
    arch = tr.arch() if hasattr(tr, "arch") else None
    if arch:                               # the archive survives restarts (memory does not)
        for it in arch.read("news", since):
            for s in it.get("symbols") or [it.get("symbol")]:
                add(s, it["ts"], it.get("title"), it.get("category"), it.get("sent"), it.get("source"), it.get("url"))
    if getattr(tr, "feeder", None):
        for it in tr.feeder.list(since_ts=since, limit=5000):
            for s in it.get("symbols") or [it["symbol"]]:
                add(s, it["ts"], it["title"], it.get("category"), it.get("sent"), it.get("source"), it.get("url"))
    if getattr(tr, "pro", None):
        try:
            for it in tr.pro.news_list(None, since):
                add(it.get("symbol"), it["ts"], it["title"], it.get("category") or "other", it.get("sent"), "Dhan", it.get("url"))
        except Exception:
            pass
    if getattr(tr, "results", None):
        names = tr.feeder_names()
        for r in tr.results.table(names):
            if r.get("filed") and r["filed"] >= since:
                g = r.get("pat_yoy") if r.get("pat_yoy") is not None else r.get("pat_qoq")
                add(r["symbol"], r["filed"], tr.results.headline(r), "results",
                    1 if (g or 0) > 0 else -1 if (g or 0) < 0 else 0, "NSE results", r.get("url"))
    out.sort(key=lambda x: -x["ts"])
    return out


def _oi_entries(tr, now, news5):
    """5-day OI build-ups that look like a big player entering."""
    hist = getattr(tr, "hist", None)
    if not hist or not getattr(hist, "stock_days", None):
        return []
    out = []
    for r in hist.stock_table(5):
        fut, ce, pe = r.get("fut_oi_5d"), r.get("ce_oi_5d"), r.get("pe_oi_5d")
        fs, cs, ps = r.get("fut_streak") or 0, r.get("ce_streak") or 0, r.get("pe_streak") or 0
        why = []
        if fut is not None and fut >= 15 and fs >= 3:
            why.append(f"futures OI {fut:+.0f}% in 5 days, rising {fs} days in a row ({r.get('fut_dom') or '-'})")
        if ce is not None and ce >= 40 and cs >= 3:
            why.append(f"CALL OI {ce:+.0f}% in 5 days, {cs} days up ({r.get('ce_dom') or '-'})")
        if pe is not None and pe >= 40 and ps >= 3:
            why.append(f"PUT OI {pe:+.0f}% in 5 days, {ps} days up ({r.get('pe_dom') or '-'})")
        if not why:
            continue
        sym = r["symbol"]
        # direction: futures activity first (LB/SC bullish, SB/LU bearish), else option writing
        dom = r.get("fut_dom") or r.get("fut_run")
        d = "UP" if dom in ("LB", "SC") else "DOWN" if dom in ("SB", "LU") else (
            "UP" if (pe or 0) > (ce or 0) else "DOWN")              # put writing = support, call writing = cap
        try:
            strikes = [{"strike": s["strike"], "opt": s["opt"], "oi_chg": s["oi_chg"], "streak": s["oi_streak"],
                        "labels": s.get("labels")} for s in hist.strike_build(sym, 5, limit=3)]
        except Exception:
            strikes = []
        n5 = news5.get(sym, 0)
        size = max(fut or 0, (ce or 0) / 2.5, (pe or 0) / 2.5)
        out.append({"symbol": sym, "dir": d, "why": "; ".join(why), "fut_oi_5d": fut, "ce_oi_5d": ce, "pe_oi_5d": pe,
                    "price_5d": r.get("undl_chg_pct"), "spot": r.get("undl"), "date": r.get("date"),
                    "news_5d": n5, "unexplained": n5 == 0, "strikes": strikes,
                    "score": round(min(10, 3 + size / 10 + max(fs, cs, ps) / 2 + (2 if n5 == 0 else 0)), 1)})
    out.sort(key=lambda x: -x["score"])
    return out


def pre_news_hits(report, items, seen):
    """Live: news items for stocks whose OI was building before any news (the morning 'waiting for
    news' list). Returns [(entry, item)] once per stock (`seen` = symbols already alerted)."""
    waiting = {e["symbol"]: e for e in (report or {}).get("oi_entry") or []}
    out = []
    for it in items:
        for s in it.get("symbols") or [it.get("symbol")]:
            if s in waiting and s not in seen:
                seen.add(s)
                out.append((waiting[s], it))
    return out


def build(tr, now=None):
    now = now or datetime.now(IST)
    since = last_close(now).timestamp()
    news = _news(tr, since)
    news5_items = _news(tr, (now - timedelta(days=5)).timestamp())
    news5 = {}
    for n in news5_items:
        news5[n["symbol"]] = news5.get(n["symbol"], 0) + 1
    orders = [n for n in news if n["category"] in ("order", "deal", "results")]
    oi = _oi_entries(tr, now, news5)
    # watchlist: per stock, news score (weighted by category and sentiment) + OI entry score
    w = {}
    for n in news:
        x = w.setdefault(n["symbol"], {"symbol": n["symbol"], "news": 0.0, "pos": 0, "neg": 0, "items": 0, "cats": set()})
        x["news"] += NEWS_W.get(n["category"], 0.5) * (1 if n["sent"] >= 0 else 1)
        x["pos"] += n["sent"] > 0
        x["neg"] += n["sent"] < 0
        x["items"] += 1
        x["cats"].add(n["category"])
    for e in oi:
        x = w.setdefault(e["symbol"], {"symbol": e["symbol"], "news": 0.0, "pos": 0, "neg": 0, "items": 0, "cats": set()})
        x["oi"] = e
    rows = []
    for x in w.values():
        news_dir = "UP" if x["pos"] > x["neg"] else "DOWN" if x["neg"] > x["pos"] else None
        e = x.get("oi")
        s = min(5.0, x["news"]) + (min(5.0, e["score"] / 2) if e else 0)
        agree = bool(e and news_dir and e["dir"] == news_dir)
        if agree:
            s += 1.5
        # the pattern to catch: positions are built quietly in the 5 days BEFORE the news, then the news
        # lands and the stock is hyped at once. News since the last close on a stock whose OI was already
        # building = the strongest case.
        pre_news = bool(e and x["items"])
        if pre_news:
            s += 1.5
        rows.append({"symbol": x["symbol"], "score": round(min(10, s), 1),
                     "dir": news_dir or (e["dir"] if e else None), "news": x["items"], "pos": x["pos"], "neg": x["neg"],
                     "categories": sorted(x["cats"]), "oi_entry": bool(e), "oi_unexplained": bool(e and e["unexplained"]),
                     "agree": agree, "pre_news_build": pre_news, "oi_why": e["why"] if e else ""})
    rows.sort(key=lambda r: -r["score"])
    return {"generated": now.strftime("%Y-%m-%d %H:%M"), "since": datetime.fromtimestamp(since, IST).strftime("%d-%m %H:%M"),
            "watchlist": rows[:60], "orders": orders[:150], "oi_entry": oi[:60], "news": news[:600],
            "counts": {"news": len(news), "orders": len(orders), "oi_entry": len(oi),
                       "oi_unexplained": sum(1 for e in oi if e["unexplained"])}}


def save(report, folder):
    os.makedirs(folder, exist_ok=True)
    path = os.path.join(folder, report["generated"][:10] + ".json")
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False)
    os.replace(tmp, path)
    return path
