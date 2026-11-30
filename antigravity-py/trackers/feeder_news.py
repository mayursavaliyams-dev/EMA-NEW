"""Feeder.co news for the stock-options side tracker (DISPLAY ONLY — never drives trades).

The user's Feeder account follows ~10,000 feeds (NSE/BSE, Google News queries per F&O stock,
business sites, global, regulators ...). That is a firehose: most posts are duplicates, foreign
disclosures, off-topic hits of a Google query, or market-wide summaries. This module:

  1. FeederClient  — talks to Feeder's MCP server (https://feeder.co/mcp, OAuth bearer token from
                     `feeder.json`, created once by `tools/feeder_login.py`; refreshed automatically).
  2. NewsFilter    — keeps only posts whose HEADLINE names an F&O stock (alias table, longest match
                     first, symbol tickers case-sensitive), drops duplicates across feeds, foreign /
                     non-Latin posts and multi-stock market summaries, and tags each kept post with
                     a category (results, order, deal, broker, rating, legal, mgmt, fda, corp, price)
                     and a rule-based sentiment (+1 / 0 / -1).

Kept items use the news-hub shape (source/symbol/id/time/ts/title/summary/url) plus
`sentiment`, `sent`, `category`, `copies`, `feeds`, so alerts match them like NSE / Google news.
"""
import os
import re
import json
import time
import threading
from collections import Counter, deque
from datetime import datetime, timezone, timedelta

import httpx

IST = timezone(timedelta(hours=5, minutes=30))
MCP_URL = "https://feeder.co/mcp"
TOKEN_URL = "https://feeder.co/1/oauth2/token"

# ---------------------------------------------------------------------------
# Aliases: how the media names F&O companies. Auto aliases come from the exchange name; these
# overrides add the common short forms and fix abbreviated master names.
ALIASES = {
    "RELIANCE": ["Reliance Industries", "RIL", "Reliance Jio", "Reliance Retail"],
    "TCS": ["Tata Consultancy", "TCS"], "INFY": ["Infosys"], "WIPRO": ["Wipro"], "HCLTECH": ["HCLTech", "HCL Tech", "HCL Technologies"],
    "TECHM": ["Tech Mahindra"], "LTIM": ["LTIMindtree", "LTI Mindtree"], "HDFCBANK": ["HDFC Bank"], "ICICIBANK": ["ICICI Bank"],
    "SBIN": ["SBI", "State Bank of India"], "AXISBANK": ["Axis Bank"], "KOTAKBANK": ["Kotak Mahindra Bank", "Kotak Bank"],
    "INDUSINDBK": ["IndusInd Bank", "IndusInd"], "BANKBARODA": ["Bank of Baroda", "BoB"], "PNB": ["Punjab National Bank", "PNB"],
    "CANBK": ["Canara Bank"], "UNIONBANK": ["Union Bank of India"], "IDFCFIRSTB": ["IDFC First Bank", "IDFC First"],
    "FEDERALBNK": ["Federal Bank"], "BANDHANBNK": ["Bandhan Bank"], "AUBANK": ["AU Small Finance", "AU Bank"], "RBLBANK": ["RBL Bank"],
    "YESBANK": ["Yes Bank"], "INDIANB": ["Indian Bank"], "BANKINDIA": ["Bank of India"],
    "BAJFINANCE": ["Bajaj Finance"], "BAJAJFINSV": ["Bajaj Finserv"], "BAJAJ-AUTO": ["Bajaj Auto"], "JIOFIN": ["Jio Financial", "Jio Finance"],
    "SHRIRAMFIN": ["Shriram Finance"], "CHOLAFIN": ["Cholamandalam"], "MUTHOOTFIN": ["Muthoot Finance"], "MANAPPURAM": ["Manappuram"],
    "LICHSGFIN": ["LIC Housing"], "LICI": ["LIC", "Life Insurance Corporation"], "SBILIFE": ["SBI Life"], "HDFCLIFE": ["HDFC Life"],
    "ICICIPRULI": ["ICICI Prudential Life", "ICICI Pru Life"], "ICICILIFE": ["ICICI Prudential Life", "ICICI Pru Life"], "ICICIGI": ["ICICI Lombard"], "HDFCAMC": ["HDFC AMC", "HDFC Asset"],
    "PFC": ["Power Finance Corporation", "PFC"], "RECLTD": ["REC Ltd", "REC Limited", "REC"], "IRFC": ["IRFC", "Indian Railway Finance"],
    "LT": ["Larsen & Toubro", "Larsen and Toubro", "L&T"], "M&M": ["Mahindra & Mahindra", "Mahindra and Mahindra", "M&M"],
    "MARUTI": ["Maruti Suzuki", "Maruti"], "TATAMOTORS": ["Tata Motors"], "TMPV": ["Tata Motors"], "TATASTEEL": ["Tata Steel"],
    "TATAPOWER": ["Tata Power"], "TATACONSUM": ["Tata Consumer"], "TATAELXSI": ["Tata Elxsi"], "TATATECH": ["Tata Technologies"],
    "TITAN": ["Titan"], "TRENT": ["Trent Ltd", "Trent shares", "Trent share", "Trent stock", "Trent Q1", "Trent Q2", "Trent Q3", "Trent Q4", "Zudio", "Westside"], "ITC": ["ITC"], "HINDUNILVR": ["Hindustan Unilever", "HUL"], "NESTLEIND": ["Nestle India"],
    "BRITANNIA": ["Britannia"], "DABUR": ["Dabur"], "MARICO": ["Marico"], "GODREJCP": ["Godrej Consumer"], "COLPAL": ["Colgate"],
    "BHARTIARTL": ["Bharti Airtel", "Airtel"], "IDEA": ["Vodafone Idea", "Vi"], "INDUSTOWER": ["Indus Towers"],
    "ADANIENT": ["Adani Enterprises"], "ADANIPORTS": ["Adani Ports"], "ADANIGREEN": ["Adani Green"], "ADANIENSOL": ["Adani Energy Solutions"],
    "ADANIPOWER": ["Adani Power"], "AMBUJACEM": ["Ambuja Cement", "Ambuja Cements"], "ULTRACEMCO": ["UltraTech"], "SHREECEM": ["Shree Cement"],
    "ONGC": ["ONGC", "Oil and Natural Gas"], "IOC": ["Indian Oil", "IOC", "IOCL"], "BPCL": ["BPCL", "Bharat Petroleum"],
    "HINDPETRO": ["HPCL", "Hindustan Petroleum"], "GAIL": ["GAIL"], "OIL": ["Oil India"], "PETRONET": ["Petronet"],
    "NTPC": ["NTPC"], "POWERGRID": ["Power Grid"], "NHPC": ["NHPC"], "COALINDIA": ["Coal India"], "BHEL": ["BHEL", "Bharat Heavy Electricals"],
    "BEL": ["Bharat Electronics", "BEL"], "HAL": ["Hindustan Aeronautics", "HAL"], "BDL": ["Bharat Dynamics"], "MAZDOCK": ["Mazagon Dock"],
    "SUNPHARMA": ["Sun Pharma"], "DRREDDY": ["Dr Reddy", "Dr. Reddy"], "CIPLA": ["Cipla"], "DIVISLAB": ["Divi's", "Divis Lab"],
    "LUPIN": ["Lupin"], "AUROPHARMA": ["Aurobindo"], "ZYDUSLIFE": ["Zydus"], "TORNTPHARM": ["Torrent Pharma"], "BIOCON": ["Biocon"],
    "APOLLOHOSP": ["Apollo Hospitals"], "MAXHEALTH": ["Max Healthcare"], "FORTIS": ["Fortis"],
    "HEROMOTOCO": ["Hero MotoCorp", "Hero Moto"], "EICHERMOT": ["Eicher Motors", "Royal Enfield"], "TVSMOTOR": ["TVS Motor"],
    "ASHOKLEY": ["Ashok Leyland"], "BOSCHLTD": ["Bosch"], "MOTHERSON": ["Samvardhana Motherson", "Motherson"], "BHARATFORG": ["Bharat Forge"],
    "HINDALCO": ["Hindalco"], "JSWSTEEL": ["JSW Steel"], "JINDALSTEL": ["Jindal Steel"], "SAIL": ["SAIL", "Steel Authority"],
    "VEDL": ["Vedanta"], "HINDZINC": ["Hindustan Zinc"], "NMDC": ["NMDC"], "NATIONALUM": ["Nalco", "National Aluminium"],
    "ASIANPAINT": ["Asian Paints"], "PIDILITIND": ["Pidilite"], "DMART": ["DMart", "Avenue Supermarts"], "NYKAA": ["Nykaa"],
    "ETERNAL": ["Eternal", "Zomato", "Blinkit"], "SWIGGY": ["Swiggy"], "PAYTM": ["Paytm", "One 97"], "POLICYBZR": ["PB Fintech", "Policybazaar"],
    "NAUKRI": ["Info Edge", "Naukri"], "IRCTC": ["IRCTC"], "INDIGO": ["IndiGo", "InterGlobe"], "DLF": ["DLF"], "GODREJPROP": ["Godrej Properties"],
    "LODHA": ["Lodha", "Macrotech"], "OBEROIRLTY": ["Oberoi Realty"], "PRESTIGE": ["Prestige Estates"], "PHOENIXLTD": ["Phoenix Mills"],
    "DIXON": ["Dixon"], "POLYCAB": ["Polycab"], "HAVELLS": ["Havells"], "SIEMENS": ["Siemens"], "ABB": ["ABB"], "CGPOWER": ["CG Power"],
    "PERSISTENT": ["Persistent Systems"], "COFORGE": ["Coforge"], "MPHASIS": ["Mphasis"], "KPITTECH": ["KPIT"], "OFSS": ["Oracle Financial"],
    "CDSL": ["CDSL"], "BSE": ["BSE Ltd", "BSE shares"], "MCX": ["MCX shares", "MCX share", "MCX stock", "MCX Q2", "MCX Q3", "Multi Commodity Exchange"],
    "MOTILALOFS": ["Motilal Oswal Financial", "MOFSL shares", "Motilal Oswal shares"], "ANGELONE": ["Angel One"],
    "UPL": ["UPL Ltd", "UPL Limited", "UPL shares", "UPL share", "UPL stock", "UPL's", "UPL Q1", "UPL Q2", "UPL Q3", "UPL Q4",
            "UPL Corp", "UPL SAS", "Advanta Enterprises"], "PIIND": ["PI Industries"], "SRF": ["SRF"], "DEEPAKNTR": ["Deepak Nitrite"], "TIINDIA": ["Tube Investments"],
    "APLAPOLLO": ["APL Apollo"], "JSWENERGY": ["JSW Energy"], "SUZLON": ["Suzlon"], "INOXWIND": ["Inox Wind"], "WAAREEENER": ["Waaree"],
    "PREMIERENE": ["Premier Energies"], "ATHERENERG": ["Ather Energy"], "HYUNDAI": ["Hyundai Motor India"], "KAYNES": ["Kaynes"],
    "GVT&D": ["GE Vernova T&D", "GE T&D India"], "ENRIN": ["Siemens Energy India"], "SUPREMEIND": ["Supreme Industries"],
    "360ONE": ["360 ONE WAM", "360 One"], "NBCC": ["NBCC"], "CONCOR": ["Container Corporation", "Concor"],
}
# phrases that contain an alias but are NOT the Indian F&O company
BLOCK = ["ITC Hotels", "Tata Motors Finance", "Bajaj Housing", "M&M's", "M&M’s", "Trent Bridge", "Supreme Court",
         "Siemens AG", "Siemens Healthineers", "Siemens Energy AG", "Siemens Energy Locks", "GE Vernova LLC", "GE Vernova Inc",
         "GE Vernova (GEV)", "Titan submarine", "Indian Bank Association", "Indian Banks' Association", "Tata Sons",
         "Trent Williams", "Severn Trent", "Trent Alexander", "Siemens Energy shares"]
FOREIGN = r"(\bXetra\b|\bEUR\s?\d|\bNYSE:|\bNasdaq:|\(NYSE|\(NASDAQ|\bForm 4\b|\bForm 8-K\b|\$\d)"
# tickers that are ordinary words / too short — never match them as bare tickers
NO_BARE = {"IDEA", "TITAN", "TRENT", "OIL", "SAIL", "BEL", "HAL", "LT", "PNB", "REC", "BSE", "MCX", "ABB", "UPL", "SRF", "DLF",
           "GAIL", "IOC", "PFC", "ITC", "BDL", "CDSL", "NHPC", "NTPC", "NMDC", "LICI", "IRFC", "BHEL", "VI"}
_SUFFIX = {"LTD", "LIMITED", "LT", "CO", "CORP", "CORPORATION", "COMPANY", "INDIA", "THE", "OF", "AND", "&", "SERV", "SERVICES",
           "INDUSTRIES", "IND", "ENTERPRISES", "HOLDINGS", "(INDIA)", "PVT", "PRIVATE", "INTERNATIONAL", "INTL"}

# Same name, different meaning (checked on the whole title, source included). Seen on DP545, 30-11-2026:
# "serious UPL injury" (Ukrainian Premier League), "GST ... ITC Amendment" (input tax credit),
# "Lupin, Das Boot scribe to adapt ... novel" (TV series), "Siemens appoints ... - Utilities Middle East",
# "Siemens Energy surges" (German Siemens Energy AG), "e-bike with Bosch SX", "Bosch ... Amazon DSP ROAS",
# "Cops pose as Zomato delivery boys".
OTHER_MEANING = {
    "UPL": r"\b(football|league|injur\w*|match|goal|club|striker|midfielder|coach|Shakhtar|Dynamo|Ukrain\w*|premier league)\b",
    # (a bare "GST" is not enough: "ITC rises after GST cut on cigarettes" is ITC news)
    "ITC": r"\b(input tax|tax credit|ITC (amendment|claims?|reversal|mismatch|refunds?|eligibility|availment|rules?)|claim ITC|avail ITC|GSTR-?\d*)\b",
    "LUPIN": r"\b(netflix|series|season|episode|novel|scribe|adapt\w*|drama|heist|omar sy|arsène|arsene|thriller|ACT4)\b",
    "SIEMENS": r"(Siemens Energy(?!\s+India)|Siemens AG|Healthineers|Siemens Mobility(?!\s+India)|Middle East|Germany|German|Munich|Erlangen)",
    "BOSCHLTD": r"(e-?bikes?|Bosch SX|Bosch Rexroth|Bosch (home|appliances?|power tools)|Amazon DSP|ROAS|GmbH|Stuttgart)",
    "ETERNAL": r"\b(delivery (boy|agent|executive|partner|rider)s?|cops|police|pose[sd]? as)\b",
    "SWIGGY": r"\b(delivery (boy|agent|executive|partner|rider)s?|cops|police|pose[sd]? as)\b",
}
# Notices that name a listed company but carry no news for its stock.
NOTICE = r"\b(recruitment|vacanc(y|ies)|apply online|admit card|exam date|result for posts|job openings?|bank holidays?|banks? (to )?remain closed|branch closures?)\b"
# A company named as the CUSTOMER of someone else's order ("BEML bags order from Coal India",
# "Jindal wins two ONGC contracts") is not news for that company's stock.
_CUSTOMER_BEFORE = r"\b(from|by)\s+(the\s+)?$"
_CUSTOMER_AFTER = r"^('s)?\s+(\d+[\s-]*(year|yr|month)s?\s+)?(order|contract|tender|project)s?\b"
_WIN = r"\b(wins?|won|winning|bags?|bagged|secures?|secured|securing|bags|receives?|received|gets?|bagging|order win|l1)\b"
_GENERIC = {"BANK", "FINANCE", "POWER", "ENERGY", "STEEL", "MOTORS", "MOTOR", "CEMENT", "CEMENTS", "PHARMA", "PHARMACEUTICALS",
            "LABS", "LAB", "TECHNOLOGIES", "SYSTEMS", "INFRA", "INFRASTRUCTURE", "CAPITAL", "INSURANCE", "LIFE", "GENERAL",
            "HOUSING", "ELECTRONICS", "CHEMICALS", "AUTO", "METALS", "GAS", "OIL", "INDIAN", "NATIONAL", "BHARAT", "HINDUSTAN",
            "TATA", "ADANI", "BAJAJ", "JSW", "GODREJ", "HDFC", "ICICI", "SBI", "MAHINDRA", "UNITED", "NEW", "GLOBAL", "STATE"}

CATEGORIES = [   # (category, regex) — first match wins
    ("order", r"\b(auction|bid|bidding|tender) results?\b"),
    ("corp", r"\b(esops?|esos|esps|rsus?|allots?|allotment|allotted)\b"),
    ("results",r"\b(q[1-4]|quarter|results?|net profit|profit|revenue|ebitda|earnings|margin|guidance|pat)\b"),
    ("order", r"\b(order|orders|contract|bags|wins|won|secures|secured|tender|l1 bidder|loi)\b"),
    ("deal", r"\b(acquir\w*|acquisition|merger|merge|stake|block deal|bulk deal|divest\w*|buyout|joint venture|jv|qip|ofs|fund ?rais\w*|preferential)\b"),
    ("broker", r"\b(target price|price target|upgrade[sd]?|downgrade[sd]?|buy rating|sell rating|overweight|underweight|outperform|underperform|initiates|coverage|brokerage|jefferies|morgan stanley|goldman|nomura|clsa|citi|jpmorgan|ubs|bernstein|motilal|kotak institutional)\b"),
    ("rating", r"\b(crisil|icra|care ratings|india ratings|fitch|moody'?s|s&p|credit rating|rating outlook)\b"),
    ("legal", r"\b(sebi|penalty|fine[sd]?|court|nclt|nclat|probe|raid|ed |cbi|fraud|lawsuit|show cause|notice|ban|tax demand|gst demand|arbitration)\b"),
    ("fda", r"\b(usfda|us fda|fda|warning letter|form 483|eir|anda)\b"),
    ("mgmt", r"\b(ceo|cfo|md|chairman|chairperson|resign\w*|appoint\w*|steps down|board meeting|director)\b"),
    ("corp", r"\b(dividend|bonus|split|buyback|record date|rights issue|agm|egm)\b"),
    ("flows", r"\b(msci|ftse|sensex inclusion|nifty inclusion|index (rejig|inclusion|rebalanc\w*)|rebalanc\w*|rejig|inflows?|outflows?)\b"),
    ("policy", r"\b(cabinet|government|ministry|policy|tariff|duty|subsidy|pli|regulator)\b"),
    ("price", r"\b(shares?|stock|scrip)\b.*\b(jump|surge|rise|rall|gain|soar|climb|fall|drop|slump|plunge|tank|crash|decline|slide)\w*"),
]
POS = r"\b(jumps?|surges?|soars?|rall(y|ies)|climbs?|rises?|gains?|beats?|record|bags?|wins?|won|secures?|upgrade[sd]?|approval|approves|raises?|higher|profit (up|rises|jumps|grows)|growth|strong|outperform|buy rating|bonus|buyback|dividend|expands?|launch(es)?|tops?)\b"
NEG = r"\b(falls?|drops?|slumps?|plunges?|tanks?|crash(es)?|declines?|slides?|misses?|downgrade[sd]?|penalty|fine[sd]?|raid|probe|fraud|resigns?|steps down|loss|losses|cuts?|weak|warning letter|default|ban(ned)?|delay(ed)?|halt|lawsuit|lower|underperform|sell rating|tax demand|shut|recall|strike)\b"
MARKET_WIDE = r"\b(sensex|nifty|midcap|smallcap|large-?cap|market breadth|stocks to watch|top gainers|top losers|market (wrap|close|today)|closing bell|opening bell|stock market live)\b"


def _norm(t):
    t = re.sub(r"\s+-\s+[^-]{2,60}$", "", t or "")          # drop " - Source" suffix (Google News)
    return re.sub(r"[^a-z0-9]+", " ", t.lower()).strip()[:90]


class NewsFilter:
    def __init__(self, stocks):
        """stocks = {SYMBOL: exchange name}."""
        self.set_stocks(stocks)
        self.seen = {}                 # norm title -> item (dedupe across feeds)
        self.uuids = set()             # posts already processed (polls overlap by 2 minutes)
        self.stats = Counter()

    def set_stocks(self, stocks):
        self.stocks = dict(stocks)
        pats = []                      # (phrase, symbol, case_sensitive)
        for sym, name in self.stocks.items():
            for a in ALIASES.get(sym, []):
                # tickers / single words must match case ("Trent", "ONGC"); phrases are case-insensitive
                pats.append((a, sym, (a.isupper() and len(a) <= 5) or " " not in a))
            words = [w for w in re.sub(r"[^A-Za-z0-9&' ]", " ", name or "").split()]
            while words and words[-1].upper() in _SUFFIX:
                words.pop()
            core = [w for w in words if w.upper() not in _SUFFIX]
            if sym not in ALIASES and core:
                if len(core) >= 2:
                    pats.append((" ".join(core[:2]), sym, False))
                elif core[0].upper() not in _GENERIC and len(core[0]) >= 4:
                    pats.append((core[0].capitalize(), sym, True))      # single word: needs a capital
            if sym not in NO_BARE and len(sym) >= 3 and re.fullmatch(r"[A-Z0-9&-]+", sym):
                pats.append((sym, sym, True))
        pats.sort(key=lambda p: -len(p[0]))                  # longest first: "ITC Hotels" before "ITC"
        self._pats = [(re.compile(r"(?<![A-Za-z0-9&])" + re.escape(p) + r"(?![A-Za-z0-9&])", 0 if cs else re.I), s, p)
                      for p, s, cs in pats]
        self._block = [re.compile(r"(?<![A-Za-z0-9&])" + re.escape(b), re.I) for b in BLOCK]

    def match(self, title):
        """Stocks named in the headline (longest alias wins, spans not reused)."""
        t = re.sub(r"\s+-\s+[^-]{2,60}$", "", title or "")
        for b in self._block:
            t = b.sub(" ", t)
        taken, found = [], []
        for rx, sym, _ in self._pats:
            for m in rx.finditer(t):
                if any(m.start() < e and s < m.end() for s, e in taken):
                    continue
                taken.append((m.start(), m.end()))
                if sym not in found:
                    found.append(sym)
        return found

    def _leads(self, title, sym):
        """The headline starts with this stock's name (it is the subject, not one of many)."""
        head = re.sub(r"\s+-\s+[^-]{2,60}$", "", title)[:40]
        return any(rx.match(head) for rx, s, _ in self._pats if s == sym)

    def _customer(self, title, sym):
        """The stock is named only as the customer of another company's order/contract."""
        t = re.sub(r"\s+-\s+[^-]{2,60}$", "", title or "")
        if not re.search(_WIN, t, re.I) or self._leads(t, sym):
            return False
        for b in self._block:
            t = b.sub(" ", t)
        for rx, s, _ in self._pats:
            if s != sym:
                continue
            for m in rx.finditer(t):
                if re.search(_CUSTOMER_BEFORE, t[:m.start()][-24:], re.I) or re.search(_CUSTOMER_AFTER, t[m.end():][:40], re.I):
                    return True
        return False

    def _name_only(self, title):
        """'Adani Green Energy Ltd (541450)' — an exchange filing title with no information."""
        t = re.sub(r"\s+-\s+[^-]{2,60}$", "", title)
        t = re.sub(r"\(\s*(NSE:|BSE:)?[A-Z0-9&.\-]+\s*\)", " ", t)
        words = [w for w in re.sub(r"[^A-Za-z0-9&]", " ", t).split() if w.upper() not in _SUFFIX]
        for rx, _, p in self._pats:
            if rx.search(t):
                words = [w for w in words if w.lower() not in p.lower().split()]
        return len(words) <= 1

    @staticmethod
    def category(title):
        t = (title or "").lower()
        for cat, rx in CATEGORIES:
            if re.search(rx, t):
                return cat
        return "other"

    @staticmethod
    def sentiment(title):
        t = (title or "").lower()
        p, n = len(re.findall(POS, t)), len(re.findall(NEG, t))
        return 1 if p > n else -1 if n > p else 0

    def accept(self, post):
        """Return a news item, or None (and count why)."""
        u = post.get("uuid")
        if u:
            if u in self.uuids:
                return None            # same post again (overlapping poll window): not a new copy
            self.uuids.add(u)
            if len(self.uuids) > 200000:
                self.uuids.clear()
        self.stats["fetched"] += 1
        title = (post.get("title") or "").strip()
        if not title:
            self.stats["no title"] += 1
            return None
        latin = sum(1 for ch in title if ch.isascii())
        if latin < 0.6 * len(title):
            self.stats["non-English"] += 1
            return None
        key = _norm(title)
        dup = self.seen.get(key)
        if dup is not None:
            dup["copies"] += 1
            f = post.get("feed_title") or ""
            if f and f not in dup["feeds"] and len(dup["feeds"]) < 8:
                dup["feeds"].append(f)
            self.stats["duplicate"] += 1
            return None
        if re.search(FOREIGN, title):
            self.stats["foreign listing"] += 1
            return None
        syms = self.match(title)
        if not syms:
            self.stats["no F&O stock in headline"] += 1
            return None
        if re.search(NOTICE, title, re.I):
            self.stats["notice (jobs / holidays)"] += 1
            return None
        why = None
        for s in list(syms):
            if OTHER_MEANING.get(s) and re.search(OTHER_MEANING[s], title, re.I):
                syms.remove(s)
                why = why or "other meaning of the name"
            elif self._customer(title, s):
                syms.remove(s)
                why = why or "customer of another company's order"
        if not syms:
            self.stats[why] += 1
            return None
        if len(syms) > 3 or (re.search(MARKET_WIDE, title, re.I) and (len(syms) > 1 or not self._leads(title, syms[0]))):
            self.stats["market-wide summary"] += 1
            return None
        if self._name_only(title):
            self.stats["name-only filing"] += 1
            return None
        ts = None
        for k in ("published", "created_at", "updated"):
            if post.get(k):
                try:
                    ts = datetime.fromisoformat(str(post[k]).replace("Z", "+00:00")).timestamp()
                    break
                except ValueError:
                    pass
        ts = ts or time.time()
        if ts < time.time() - 3 * 86400:
            self.stats["older than 3 days"] += 1
            return None
        site = ""
        m = re.search(r"\s+-\s+([^-]{2,60})$", title)
        if m:
            site = m.group(1).strip()
        s = self.sentiment(title)
        item = {"source": "Feeder" + (f" · {site}" if site else ""), "symbol": syms[0], "symbols": syms,
                "id": "feeder:" + str(post.get("uuid") or key), "time": datetime.fromtimestamp(ts, IST).isoformat(), "ts": ts,
                "title": title, "summary": (post.get("summary") or "")[:400], "url": post.get("link") or "",
                "category": self.category(title), "sent": s, "sentiment": {1: "POSITIVE", -1: "NEGATIVE"}.get(s, "NEUTRAL"),
                "copies": 1, "feeds": [post.get("feed_title") or ""]}
        self.seen[key] = item
        if len(self.seen) > 50000:                      # bounded memory
            for k in list(self.seen)[:10000]:
                del self.seen[k]
        self.stats["kept"] += 1
        return item


# ---------------------------------------------------------------------------
class FeederClient:
    """Minimal MCP (streamable HTTP) client for Feeder's get_posts tool."""

    def __init__(self, path, url=MCP_URL, token_url=TOKEN_URL):
        self.path, self.url, self.token_url = path, url, token_url
        self._http = httpx.Client(timeout=30)
        self._sid = None
        self._id = 0
        self.error = None

    def creds(self):
        try:
            with open(self.path, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            return {}

    def available(self):
        return bool(self.creds().get("access_token"))

    def _save(self, c):
        tmp = self.path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(c, f)
        os.replace(tmp, self.path)

    def refresh(self):
        c = self.creds()
        if not c.get("refresh_token"):
            raise RuntimeError("Feeder token expired and no refresh token — run tools/feeder_login.py again")
        data = {"grant_type": "refresh_token", "refresh_token": c["refresh_token"], "client_id": c.get("client_id", "")}
        r = self._http.post(c.get("token_url") or self.token_url, data=data)
        if r.status_code != 200:
            raise RuntimeError(f"Feeder token refresh failed HTTP {r.status_code}: {r.text[:160]}")
        t = r.json()
        c["access_token"] = t["access_token"]
        if t.get("refresh_token"):
            c["refresh_token"] = t["refresh_token"]
        c["expires_at"] = time.time() + float(t.get("expires_in") or 0) if t.get("expires_in") else None
        self._save(c)
        self._sid = None

    def _rpc(self, method, params=None, notify=False, retry=True):
        c = self.creds()
        h = {"Authorization": "Bearer " + c.get("access_token", ""), "Content-Type": "application/json",
             "Accept": "application/json, text/event-stream", "MCP-Protocol-Version": "2025-06-18"}
        if self._sid:
            h["Mcp-Session-Id"] = self._sid
        body = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            body["params"] = params
        if not notify:
            self._id += 1
            body["id"] = self._id
        r = self._http.post(self.url, headers=h, json=body)
        if r.status_code == 401 and retry:
            self.refresh()
            if method != "initialize":
                self._init()
            return self._rpc(method, params, notify, retry=False)
        if r.status_code == 404 and self._sid and retry:          # session expired
            self._sid = None
            self._init()
            return self._rpc(method, params, notify, retry=False)
        if r.status_code >= 400:
            raise RuntimeError(f"Feeder MCP HTTP {r.status_code}: {r.text[:200]}")
        if r.headers.get("mcp-session-id"):
            self._sid = r.headers["mcp-session-id"]
        if notify:
            return None
        txt = r.text
        if "text/event-stream" in r.headers.get("content-type", ""):
            msgs = [json.loads(l[5:].strip()) for l in txt.splitlines() if l.startswith("data:") and l[5:].strip()]
            msg = next((m for m in msgs if m.get("id") == body["id"]), msgs[-1] if msgs else {})
        else:
            msg = json.loads(txt) if txt.strip() else {}
        if msg.get("error"):
            raise RuntimeError(f"Feeder MCP error: {msg['error']}")
        return msg.get("result")

    def _init(self):
        self._sid = None
        self._rpc("initialize", {"protocolVersion": "2025-06-18", "capabilities": {},
                                 "clientInfo": {"name": "antigravity-tracker", "version": "1"}}, retry=True)
        self._rpc("notifications/initialized", notify=True)

    def call(self, tool, args):
        if not self._sid:
            self._init()
        res = self._rpc("tools/call", {"name": tool, "arguments": args}) or {}
        if res.get("isError"):
            raise RuntimeError(f"Feeder {tool}: {str(res.get('content'))[:200]}")
        if res.get("structuredContent"):
            return res["structuredContent"]
        for part in res.get("content") or []:
            if part.get("type") == "text":
                try:
                    return json.loads(part["text"])
                except ValueError:
                    return {"text": part["text"]}
        return {}

    def latest(self, known, page=100, max_pages=10):
        """Newest posts first (Feeder's arrival order), paging until a page holds only posts we have
        already processed. Arrival order matters: Google News items often arrive hours after their
        'published' time, so a published-time window would miss them."""
        out = []
        for i in range(max_pages):
            d = self.call("get_posts", {"limit": page, "offset": i * page})
            posts = d.get("posts") or []
            out.extend(posts)
            if len(posts) < page or (posts and all(p.get("uuid") in known for p in posts)):
                break
        return out

    def posts_since(self, since_ts, page=100, max_pages=10):
        """Newest-first posts published after `since_ts` (paged)."""
        out = []
        iso = datetime.fromtimestamp(since_ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        for i in range(max_pages):
            d = self.call("get_posts", {"from_timestamp": iso, "limit": page, "offset": i * page})
            posts = d.get("posts") or []
            out.extend(posts)
            if len(posts) < page:
                break
        return out


# ---------------------------------------------------------------------------
class FeederNews:
    """Background poller: Feeder -> filter -> kept items (and the tracker's news hub)."""

    def __init__(self, path, stocks=None, client=None, keep=3000):
        self.client = client or FeederClient(path)
        self.filter = NewsFilter(stocks or {})
        self.items = deque(maxlen=keep)
        self._lock = threading.Lock()
        self.last_poll = None
        self.since = time.time() - 6 * 3600              # first poll: last 6 hours
        self.error = None
        self.polls = 0

    def available(self):
        return self.client.available()

    def set_stocks(self, stocks):
        if set(stocks) != set(self.filter.stocks):
            self.filter.set_stocks(stocks)

    def poll(self):
        t0 = time.time()
        try:
            posts = self.client.latest(self.filter.uuids, max_pages=10 if self.polls else 20)
            self.error = None
        except Exception as e:
            self.error = f"{type(e).__name__}: {e}"[:200]
            return []
        kept = []
        for p in reversed(posts):                       # oldest first, so duplicates point at the first story
            it = self.filter.accept(p)
            if it:
                kept.append(it)
        with self._lock:
            self.items.extend(kept)
        self.since = t0
        self.polls += 1
        self.last_poll = datetime.now(IST).strftime("%H:%M:%S")
        return kept

    def list(self, symbol=None, category=None, sentiment=None, since_ts=None, limit=200):
        with self._lock:
            items = list(self.items)
        if symbol:
            items = [i for i in items if symbol.upper() in i["symbols"]]
        if category:
            items = [i for i in items if i["category"] == category]
        if sentiment:
            items = [i for i in items if i["sentiment"] == sentiment.upper()]
        if since_ts is not None:
            items = [i for i in items if i["ts"] >= since_ts]
        items.sort(key=lambda i: -i["ts"])
        return items[:limit]

    def status(self):
        st = dict(self.filter.stats)
        return {"available": self.available(), "error": self.error, "polls": self.polls, "last_poll": self.last_poll,
                "kept_now": len(self.items), "stats": st,
                "keep_pct": round(100 * st.get("kept", 0) / st["fetched"], 1) if st.get("fetched") else None}
