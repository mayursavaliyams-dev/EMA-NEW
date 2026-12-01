"""BSE corporate announcements for the F&O stocks (DISPLAY ONLY — never drives trades).

Source: BSE's own public RSS  https://www.bseindia.com/data/xml/announcements.xml
(the whole day's filings, ~160 KB gzipped). The BSE JSON API refuses automated clients, so it
is not used. Each item carries the BSE scrip code; the scrip code is joined to the NSE symbol
through the ISIN in the Dhan instrument master (BSE,E row ISIN == NSE,E row ISIN).

The point: an order / result / deal that also shows up as an official exchange filing is
confirmed news, not a rumour. Items go into the news hub next to the NSE filings, into the
archive, and through the pre-news OI check like any other headline.
"""
import csv
import os
import re
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timezone, timedelta

import httpx

IST = timezone(timedelta(hours=5, minutes=30))
RSS = "https://www.bseindia.com/data/xml/announcements.xml"
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36")

# filings that say nothing about the business (kept out of the news list)
ROUTINE = re.compile(
    r"trading window|newspaper (publication|advertisement)|postal ballot|e-?voting|loss of share|"
    r"duplicate share|certificate under regulation 7|regulation 74\(5\)|compliance certificate|"
    r"closure of trading|investor grievance|change in (company secretary|compliance officer)|"
    r"intimation of record date for interest|reg\. 39 ?\(3\)|issue of duplicate", re.I)

# no text at all ("Enclosed", "Please refer the enclosed file", ".")
VAGUE = re.compile(r"^\W*(please\s+)?((refer|find|see)\s+)?(the\s+)?(enclosed|attached)?(\s+(file|herewith|document))?\W*$", re.I)


def isin_map(master_path, fo_symbols=None):
    """{BSE scrip code: NSE symbol} from the Dhan detailed master (joined on ISIN)."""
    nse, bse = {}, {}
    with open(master_path, newline="", encoding="utf-8", errors="replace") as f:
        for r in csv.DictReader(f):
            if r.get("SEGMENT") != "E" or not r.get("ISIN"):
                continue
            if r.get("EXCH_ID") == "NSE" and r.get("SERIES") in ("EQ", "BE"):
                nse[r["ISIN"]] = r.get("UNDERLYING_SYMBOL") or r.get("SYMBOL_NAME")
            elif r.get("EXCH_ID") == "BSE":
                bse[r["SECURITY_ID"]] = r["ISIN"]
    out = {}
    for code, isin in bse.items():
        sym = nse.get(isin)
        if sym and (fo_symbols is None or sym in fo_symbols):
            out[code] = sym
    return out


def _dt(s):
    for fmt in ("%d-%b-%Y %H:%M:%S", "%d %b %Y %H:%M:%S"):
        try:
            return datetime.strptime((s or "").strip(), fmt).replace(tzinfo=IST)
        except ValueError:
            pass
    return None


def parse(xml_bytes, code_to_sym):
    """RSS -> [{source: 'BSE', symbol, id, time, ts, title, summary, url, company}] for mapped scrips."""
    root = ET.fromstring(xml_bytes)
    out = []
    for it in root.findall(".//item"):
        code = (it.findtext("scripcode") or "").strip()
        sym = code_to_sym.get(code)
        if not sym:
            continue
        dt = _dt(it.findtext("pubDate"))
        if not dt:
            continue
        desc = re.sub(r"\s+", " ", it.findtext("description") or "").strip(" .")
        company = re.sub(r"\s*\(\d+\)\s*$", "", it.findtext("title") or "").strip()
        url = (it.findtext("link") or "").strip()
        if not desc or ROUTINE.search(desc) or VAGUE.match(desc):
            continue
        uid = os.path.splitext(os.path.basename(url))[0] or f"{code}:{int(dt.timestamp())}"
        out.append({"source": "BSE", "symbol": sym, "symbols": [sym], "id": "bse:" + uid, "company": company,
                    "time": dt.isoformat(), "ts": dt.timestamp(), "title": f"{company}: {desc}"[:300],
                    "summary": desc[:400], "url": url, "filing": True})
    return out


class BseNews:
    def __init__(self, master_path, http=None):
        self.master_path = master_path
        self._c = http or httpx.Client(headers={"User-Agent": UA, "Accept": "application/rss+xml, */*"},
                                       timeout=60, follow_redirects=True)
        self._map, self._map_day = {}, None
        self.seen = set()
        self.stats = {"polls": 0, "items": 0, "new": 0, "mapped_scrips": 0, "last_error": None, "last_poll": None}

    def code_map(self, fo_symbols):
        day = datetime.now(IST).strftime("%Y-%m-%d")
        if self._map_day != day or not self._map:
            if os.path.exists(self.master_path):
                self._map = isin_map(self.master_path, set(fo_symbols) if fo_symbols else None)
                self._map_day = day
                self.stats["mapped_scrips"] = len(self._map)
        return self._map

    def poll(self, fo_symbols):
        """New F&O filings since the last poll (the first poll returns the whole day)."""
        m = self.code_map(fo_symbols)
        if not m:
            self.stats["last_error"] = "no instrument master yet (BSE code -> NSE symbol)"
            return []
        r = self._c.get(RSS)
        r.raise_for_status()
        items = parse(r.content, m)
        new = [i for i in items if i["id"] not in self.seen]
        self.seen.update(i["id"] for i in new)
        if len(self.seen) > 50000:
            self.seen = {i["id"] for i in items}
        self.stats.update(polls=self.stats["polls"] + 1, items=len(items), new=len(new), last_error=None,
                          last_poll=datetime.now(IST).strftime("%H:%M:%S"))
        return new
