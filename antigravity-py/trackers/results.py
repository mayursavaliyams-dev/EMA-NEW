"""Quarterly results (revenue, net profit, EPS) of the F&O stocks, from NSE's own filings.

DISPLAY ONLY. Source: NSE "Integrated Filing - Financials". Each filing has an XBRL file on the public
archive host (nsearchives.nseindia.com, no login, no bot check). Its OneD context is the reported
quarter, with:
    Symbol, NameOfTheCompany, NatureOfReportStandaloneConsolidated,
    DateOfStartOfReportingPeriod / DateOfEndOfReportingPeriod,
    RevenueFromOperations, ProfitLossForPeriod, BasicEarningsLossPerShareFromContinuingAndDiscontinuedOperations
(banks / insurers use other names, see the fallback lists). Amounts are in rupees; stored in crore.

  * live:     the NSE RSS (latest 20 filings) every 15 minutes; a new F&O result also goes to the news hub
  * backfill: the user's Feeder copy of the same RSS (thousands of past filings) once a day
Kept in data/results.json, so QoQ / YoY build up as quarters arrive.
"""
import html
import json
import os
import re
import threading
import time
from datetime import datetime, timedelta, timezone

import httpx

IST = timezone(timedelta(hours=5, minutes=30))
RSS = "https://nsearchives.nseindia.com/content/RSS/Integrated_Filing_Financials.xml"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"
CR = 1e7

# banks: InterestEarned; life insurers (LI taxonomy): NetPremiumIncome, ProfitLossAfterTaxAndExtraordinaryItems
REVENUE = ["RevenueFromOperations", "InterestEarned", "NetPremiumIncome", "TotalRevenueFromOperations", "Income", "TotalIncome"]
PROFIT = ["ProfitOrLossAttributableToOwnersOfParent", "ProfitLossForPeriod", "NetProfitLossForThePeriod",
          "ProfitLossForThePeriod", "ProfitLossAfterTaxAndExtraordinaryItems",
          "ProfitLossAfterTaxesMinorityInterestAndShareOfProfitLossOfAssociates"]
EPS = ["BasicEarningsLossPerShareFromContinuingAndDiscontinuedOperations", "BasicEarningsPerShareAfterExtraordinaryItems",
       "BasicEarningsLossPerShareFromContinuingOperations", "BasicEarningsPerShareBeforeExtraordinaryItems"]
_DROP = {"LIMITED", "LTD", "THE", "AND", "OF", "CO", "COMPANY", "CORPORATION", "CORP", "INDIA", "INTERNATIONAL", "INTL",
         "INTERNTL"}


def name_tokens(n):
    """Words of a company name without legal suffixes or single letters ("(I)", "L")."""
    return [x for x in re.sub(r"[^A-Z0-9 ]", " ", (n or "").upper().replace("&", " AND ")).split()
            if x not in _DROP and len(x) > 1]


def norm_name(n):
    return "".join(name_tokens(n))


def same_company(master, title, m=None, t=None):
    """Broker masters abbreviate ("SUN PHARMACEUTICAL IND L", "CROMPT GREA CON ELEC", "CENTRAL DEPO SER (I)"):
    match when the first one or two master words start the first title words. The XBRL symbol decides
    in the end, so a loose match only costs one extra file read. `m` / `t` = precomputed tokens."""
    m = name_tokens(master) if m is None else m
    t = name_tokens(title) if t is None else t
    if not m or not t:
        return False
    if "".join(m) == "".join(t):
        return True
    k = min(2, len(m))
    if len(t) < k or (k == 1 and len(m[0]) < 5):
        return False
    return all(t[i].startswith(m[i]) for i in range(k))


def _val(text, tag, ctx="OneD"):
    m = re.search(r"<[\w-]+:" + tag + r"\b[^>]*contextRef=\"" + ctx + r"\"[^>]*>\s*([^<]*?)\s*<", text)
    return html.unescape(m.group(1)) if m else None          # "M&amp;M" -> "M&M"


def _num(text, tags, ctx="OneD"):
    for t in tags:
        v = _val(text, t, ctx)
        if v not in (None, ""):
            try:
                return float(v)
            except ValueError:
                continue
    return None


def quarter_label(end):
    """2026-09-30 -> 'Q2 FY27' (Indian FY: Apr-Mar)."""
    d = datetime.strptime(end, "%Y-%m-%d")
    q = {6: 1, 9: 2, 12: 3, 3: 4}.get(d.month)
    fy = d.year + 1 if d.month >= 4 else d.year
    return f"Q{q} FY{fy % 100:02d}" if q else end


def parse_xbrl(text):
    """One filing -> {symbol, name, nature, start, end, quarter, revenue_cr, pat_cr, eps, audited} or None."""
    sym = (_val(text, "Symbol") or "").strip().upper()
    start, end = _val(text, "DateOfStartOfReportingPeriod"), _val(text, "DateOfEndOfReportingPeriod")
    if not (sym and start and end):
        return None
    try:
        days = (datetime.strptime(end, "%Y-%m-%d") - datetime.strptime(start, "%Y-%m-%d")).days
    except ValueError:
        return None
    if not 80 <= days <= 100:                    # OneD must be a quarter
        return None
    rev, pat, eps = _num(text, REVENUE), _num(text, PROFIT), _num(text, EPS)
    if rev is None and pat is None:
        return None
    return {"symbol": sym, "name": (_val(text, "NameOfTheCompany") or "").strip(),
            "nature": (_val(text, "NatureOfReportStandaloneConsolidated") or "Standalone").strip().capitalize(),
            "start": start, "end": end, "quarter": quarter_label(end),
            "revenue_cr": round(rev / CR, 2) if rev is not None else None,
            "pat_cr": round(pat / CR, 2) if pat is not None else None,
            "eps": round(eps, 2) if eps is not None else None,
            "audited": (_val(text, "WhetherResultsAreAuditedOrUnaudited") or "").strip()}


def parse_rss(text):
    """[(title, link, filed_ts)] from the NSE RSS."""
    out = []
    for it in re.findall(r"<item>(.*?)</item>", text or "", re.S):
        t = re.search(r"<title>(.*?)</title>", it, re.S)
        l = re.search(r"<link>(.*?)</link>", it, re.S)
        d = re.search(r"<pubDate>(.*?)</pubDate>", it, re.S)
        if not (t and l):
            continue
        ts = None
        if d:
            try:
                ts = datetime.strptime(d.group(1).strip(), "%d-%b-%Y %H:%M:%S").replace(tzinfo=IST).timestamp()
            except ValueError:
                ts = None
        out.append((re.sub(r"<!\[CDATA\[|\]\]>", "", t.group(1)).strip(), l.group(1).strip(), ts))
    return out


def _pct(a, b):
    if a is None or b in (None, 0):
        return None
    return round((a - b) / abs(b) * 100, 1)


class Results:
    def __init__(self, path, http=None, news=None):
        self.path = path
        self.http = http or httpx.Client(headers={"User-Agent": UA, "Accept": "*/*"}, timeout=30, follow_redirects=True)
        self.news = news                     # tracker news hub (add_external), optional
        self.q = {}                          # symbol -> {"<end>|<nature>": record}
        self.seen = set()                    # XBRL urls already processed
        self.backfill_day = None
        self.errors = {}
        self.stats = {"rss_polls": 0, "xbrl_read": 0, "fo_results": 0, "last_poll": None, "backfill": None}
        self._lock = threading.Lock()
        self._load()

    # ---------------- persistence ----------------
    def _load(self):
        try:
            with open(self.path, encoding="utf-8") as f:
                d = json.load(f)
            self.q = d.get("q") or {}
            self.seen = set(d.get("seen") or [])
            self.backfill_day = d.get("backfill_day")
        except (OSError, ValueError):
            pass

    def save(self):
        with self._lock:
            d = {"q": self.q, "seen": sorted(self.seen)[-20000:], "backfill_day": self.backfill_day}
        os.makedirs(os.path.dirname(self.path) or ".", exist_ok=True)
        tmp = self.path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(d, f, separators=(",", ":"))
        os.replace(tmp, self.path)

    # ---------------- intake ----------------
    _tok_cache = {}

    @classmethod
    def wanted(cls, title, fo_names, matcher=None):
        """F&O symbols this filing title may belong to (exchange name, or a news alias)."""
        t = name_tokens(title)
        hits = []
        for s, nm in fo_names.items():
            m = cls._tok_cache.get(nm)
            if m is None:
                m = cls._tok_cache[nm] = name_tokens(nm)
            if same_company(nm, title, m, t):
                hits.append(s)
        if not hits and matcher is not None:
            hits = matcher(title)
        return hits

    def add(self, rec, url, filed_ts, fo_symbols, live=False):
        """Store one parsed filing for an F&O symbol. Returns True when it is new or a revision."""
        if not rec or rec["symbol"] not in fo_symbols:
            return False
        rec = dict(rec, url=url, filed=filed_ts)
        key = f"{rec['end']}|{rec['nature']}"
        with self._lock:
            cur = self.q.setdefault(rec["symbol"], {}).get(key)
            if cur and (cur.get("filed") or 0) > (filed_ts or 0):
                return False                 # keep the later revision
            self.q[rec["symbol"]][key] = rec
        self.stats["fo_results"] = sum(len(v) for v in self.q.values())
        if live and self.news is not None and not cur:
            r = self.row(rec["symbol"])
            if r:
                self.news.add_external([{
                    "source": "NSE results", "symbol": rec["symbol"], "id": "res:" + url,
                    "time": datetime.fromtimestamp(filed_ts or time.time(), IST).isoformat(), "ts": filed_ts or time.time(),
                    "title": self.headline(r), "summary": "", "url": url, "category": "results",
                    "sent": 1 if (r.get("pat_yoy") or 0) > 0 else -1 if (r.get("pat_yoy") or 0) < 0 else 0}])
        return True

    def fetch(self, url):
        r = self.http.get(url)
        r.raise_for_status()
        self.stats["xbrl_read"] += 1
        return parse_xbrl(r.text)

    def ingest(self, items, fo_names, matcher=None, live=False, pause=0.4, stop=None):
        """items = [(title, xbrl url, filed_ts)]. Only F&O-looking titles are fetched. Returns stored count."""
        fo = set(fo_names)
        n = 0
        for title, url, ts in items:
            if stop and stop():
                break
            if not url.endswith(".xml") or url in self.seen:
                continue
            if not self.wanted(title, fo_names, matcher):
                self.seen.add(url)
                continue
            try:
                rec = self.fetch(url)
            except Exception as e:
                self.errors["xbrl"] = f"{type(e).__name__}: {e}"[:200]
                continue
            self.seen.add(url)
            if self.add(rec, url, ts, fo, live=live):
                n += 1
            time.sleep(pause)
        return n

    def poll_rss(self, fo_names, matcher=None):
        try:
            r = self.http.get(RSS)
            r.raise_for_status()
            items = parse_rss(r.text)
            self.errors.pop("rss", None)
        except Exception as e:
            self.errors["rss"] = f"{type(e).__name__}: {e}"[:200]
            return 0
        n = self.ingest(items, fo_names, matcher, live=True)
        self.stats["rss_polls"] += 1
        self.stats["last_poll"] = datetime.now(IST).strftime("%H:%M:%S")
        if n:
            self.save()
        return n

    def backfill_from_feeder(self, client, fo_names, matcher=None, pages=30, stop=None):
        """Past filings from the user's Feeder copy of the NSE RSS (read-only get_posts)."""
        feeds = (client.call("list_feeds", {"query": "Integrated_Filing_Financials", "limit": 20}) or {}).get("feeds") or []
        items = []
        for fd in feeds:
            for i in range(pages):
                d = client.call("get_posts", {"feed_id": fd["id"], "limit": 100, "offset": i * 100}) or {}
                posts = d.get("posts") or []
                for p in posts:
                    ts = None
                    try:
                        ts = datetime.fromisoformat(str(p.get("published")).replace("Z", "+00:00")).timestamp()
                    except (TypeError, ValueError):
                        pass
                    items.append((p.get("title") or "", p.get("link") or "", ts))
                if len(posts) < 100:
                    break
        items.sort(key=lambda x: x[2] or 0)                  # oldest first: revisions win
        n = self.ingest(items, fo_names, matcher, stop=stop)
        self.backfill_day = datetime.now(IST).strftime("%Y-%m-%d")
        self.stats["backfill"] = f"{len(items)} filings scanned, {n} F&O results stored"
        self.save()
        return n

    # ---------------- output ----------------
    def _pick(self, recs, end):
        c = recs.get(f"{end}|Consolidated")
        return c or recs.get(f"{end}|Standalone")

    def row(self, sym):
        recs = self.q.get(sym) or {}
        if not recs:
            return None
        ends = sorted({k.split("|")[0] for k in recs}, reverse=True)
        cur = self._pick(recs, ends[0])
        nat = cur["nature"]
        same = lambda e: recs.get(f"{e}|{nat}")
        d0 = datetime.strptime(cur["end"], "%Y-%m-%d")
        prev_q = next((same(e) for e in ends[1:] if 80 <= (d0 - datetime.strptime(e, "%Y-%m-%d")).days <= 100 and same(e)), None)
        prev_y = next((same(e) for e in ends[1:] if 355 <= (d0 - datetime.strptime(e, "%Y-%m-%d")).days <= 375 and same(e)), None)
        g = lambda r, k: r.get(k) if r else None
        return {"symbol": sym, "quarter": cur["quarter"], "end": cur["end"], "nature": nat, "audited": cur.get("audited"),
                "filed": cur.get("filed"), "url": cur.get("url"),
                "revenue_cr": cur.get("revenue_cr"), "pat_cr": cur.get("pat_cr"), "eps": cur.get("eps"),
                "rev_qoq": _pct(cur.get("revenue_cr"), g(prev_q, "revenue_cr")), "rev_yoy": _pct(cur.get("revenue_cr"), g(prev_y, "revenue_cr")),
                "pat_qoq": _pct(cur.get("pat_cr"), g(prev_q, "pat_cr")), "pat_yoy": _pct(cur.get("pat_cr"), g(prev_y, "pat_cr")),
                "eps_qoq": _pct(cur.get("eps"), g(prev_q, "eps")), "eps_yoy": _pct(cur.get("eps"), g(prev_y, "eps")),
                "prev_quarter": g(prev_q, "quarter"), "prev_year": g(prev_y, "quarter"),
                "margin_pct": round(cur["pat_cr"] / cur["revenue_cr"] * 100, 1) if cur.get("pat_cr") is not None and cur.get("revenue_cr") else None,
                "quarters": len(ends)}

    @staticmethod
    def headline(r):
        f = lambda v: "--" if v is None else f"{v:+.1f}%"
        return (f"{r['symbol']} {r['quarter']} results: revenue ₹{r['revenue_cr']} cr (YoY {f(r['rev_yoy'])}, QoQ {f(r['rev_qoq'])}), "
                f"net profit ₹{r['pat_cr']} cr (YoY {f(r['pat_yoy'])}), EPS {r['eps']}")

    def table(self, symbols):
        return [r for r in (self.row(s) for s in sorted(symbols)) if r]

    def status(self):
        return {**self.stats, "stocks": len(self.q), "errors": dict(self.errors), "backfill_day": self.backfill_day}
