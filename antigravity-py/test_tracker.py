"""Offline tests for the stock-options side tracker (no token, no network).

Covers: 25,000-strike allocation, live subset, re-centring, intraday new strikes, detectors
(price / OI / volume, incl. a brute-force check of the O(1) window), news matching, REST merge,
per-stock totals, VWAP, Dhan binary packets (SDK layout), Dhan 5-connection split, Dhan master
CSV, and a real WebSocket round-trip against a local fake Dhan feed server.

Run:  py test_tracker.py
"""
import os
import csv
import json
import time
import random
import struct
import asyncio
import tempfile
import threading
from datetime import datetime, timedelta

import config
from trackers import stock_options as T
from trackers import providers as P

TMP = tempfile.mkdtemp()
T.ALERTS_PATH = os.path.join(TMP, "alerts.json")          # never touch real data
T.TRENDS_PATH = os.path.join(TMP, "trends.json")
T.OIB_DIR = TMP
T.RESULTS_PATH = os.path.join(TMP, "results.json")
T.ONCE_PATH = os.path.join(TMP, "once.json")
P.DHAN_TRACKER_PATH = os.path.join(TMP, "dhan_tracker.json")   # never read the PC's real second account
T.ARCHIVE_DIR = os.path.join(TMP, "archive")
T.PREMARKET_DIR = os.path.join(TMP, "premarket")
SET = dict(T.SETTINGS, trkAlwaysOn=True, trkWarmupMin=0)
T.setting = lambda k: SET[k]
IST = T.IST
PASS = []
_TG = []


def check(name, cond, detail=""):
    assert cond, f"FAIL {name} {detail}"
    PASS.append(name)
    print("  ok ", name, detail)


def exp_ms(days):
    d = (datetime.now(IST) + timedelta(days=days)).replace(hour=15, minute=30, second=0, microsecond=0)
    return int(d.timestamp() * 1000)


def rows(n_stocks=218, strikes=60, step=10.0, base=1000.0):
    out = []
    for i in range(n_stocks):
        sym, uk = f"STK{i}", f"NSE_EQ|{1000 + i}"
        for e in (exp_ms(5), exp_ms(35)):
            for j in range(strikes):
                k = base + j * step
                for opt in ("CE", "PE"):
                    out.append({"symbol": sym, "underlying_key": uk, "name": f"STOCK {i} LIMITED", "lot": 500,
                                "expiry_ms": e, "strike": k, "opt": opt, "key": f"NSE_FNO|{sym}-{e}-{k:.0f}-{opt}",
                                "ts": f"{sym} {k:.0f} {opt}"})
    return out


class FakeProvider:
    def __init__(self, name="upstox", limit=5000, spot=1300.0):
        self.name, self.limit, self.spot = name, limit, spot
        self.sub, self.contract_calls, self.extra, self.q = set(), [], [], {}
        self.fatal = None

    def available(self):
        return True

    def load_rows(self):
        return rows()

    def load_futures(self):
        return [{"symbol": f"STK{i}", "underlying_key": f"NSE_EQ|{1000 + i}", "lot": 500, "expiry_ms": exp_ms(d),
                 "key": f"NSE_FNO|FUT{i}-{d}", "ts": f"STK{i} FUT"} for i in range(218) for d in (5, 35, 65)]

    def spots(self, keys):
        return {k: self.spot for k in keys}

    def option_contracts(self, stock):
        self.contract_calls.append(stock["symbol"])
        return self.extra

    def poll(self, keys):
        return {k: self.q[k] for k in keys if k in self.q}

    def start_feed(self, on_data, on_status):
        pass

    def set_subscription(self, keys):
        keys = set(keys)
        d = {"added": len(keys - self.sub), "removed": len(self.sub - keys)}
        self.sub = keys
        return d

    def status_text(self):
        return "fake"

    def candles(self, key, interval):
        return []


class FakeNews:
    def __init__(self):
        self.items, self.errors = {}, {}

    def poll_nse(self, force=False):
        pass

    def news_for(self, symbol, name, since_ts=None, until_ts=None, fetch=True):
        return [i for i in self.items.get(symbol, [])
                if (since_ts is None or i["ts"] >= since_ts) and (until_ts is None or i["ts"] <= until_ts)]


def make(provider=None, history=False, context=False, extra=False):
    p = provider or FakeProvider()
    n = FakeNews()
    t = T.StockOptionsTracker(None, n, detector=T.Detector(get=lambda k: SET[k]), providers={"upstox": p},
                              history=history, context=context, extra=extra)
    t.tg._send = lambda text: (_TG.append(text) or True)
    t.alerts.clear()
    t.choose_provider()
    t.u.build(p.load_rows())
    t.u.build_futures(p.load_futures())
    return t, p, n


# ---------------------------------------------------------------------------
def test_25000_allocation():
    t, p, n = make()
    r = t.rebalance()
    per = {}
    for m in t.sel.values():
        per[m["symbol"]] = per.get(m["symbol"], 0) + 1
    check("218 stocks covered", len(per) == 218, f"({len(per)})")
    check("25,000 strikes tracked", len(t.sel) == 25000, f"({len(t.sel)})")
    check("Upstox: 4,346 nearest-ATM strikes + 218 stocks + 436 futures = 5,000 streamed live",
          len(t.live_keys) == 4346 and len(t.fut_meta) == 436 and p.sub == t.live_keys | set(t.ukeys) | set(t.fut_meta)
          and len(p.sub) == 5000)
    far = max(t.sel[k]["dist"] for k in t.live_keys)
    check("live subset = nearest strikes", all(t.sel[k]["dist"] >= far - 1e-12 for k in set(t.sel) - t.live_keys))
    check("front expiry only", {m["expiry"] for m in t.sel.values()} == {(datetime.now(IST) + timedelta(days=5)).strftime("%Y-%m-%d")})
    strikes = sorted({m["strike"] for m in t.sel.values() if m["symbol"] == "STK0"})
    check("window centred on ATM", strikes[0] <= 1300 <= strikes[-1], f"({strikes[0]}..{strikes[-1]})")
    t2, p2, _ = make(FakeProvider("dhan", 25000))
    t2.rebalance()
    check("Dhan: every tracked strike + 218 stocks + 436 futures live = 25,000",
          len(t2.live_keys) == len(t2.sel) == 24346 and len(p2.sub) == 25000)
    # broker lists fewer front-expiry strikes than the budget (Upstox ~12.6k) -> next expiry fills
    p3 = FakeProvider()
    p3.load_rows = lambda: rows(strikes=30)          # 218 x 30 x 2 = 13,080 legs per expiry
    t3, _, _ = make(p3)
    t3.rebalance()
    nf = sum(1 for m in t3.sel.values() if m["front"])
    check("front expiry fully used, rest from next expiry", nf == 13080 and len(t3.sel) == 25000, f"(front {nf})")
    check("live subset prefers front expiry", all(t3.sel[k]["front"] for k in t3.live_keys))
    check("ladder defaults to front expiry", len(t3.board("STK0")) == 60 and len(t3.expiries("STK0")) == 2)


def test_recentre_and_new_strikes():
    t, p, n = make()
    t.rebalance()
    p.spot = 1400.0
    r = t.rebalance()
    strikes = sorted({m["strike"] for m in t.sel.values() if m["symbol"] == "STK0"})
    check("re-centres when spot moves", strikes[0] <= 1400 <= strikes[-1] and r["added"] == r["removed"] > 0,
          f"(+{r['added']} -{r['removed']})")
    p.spot = 1585.0                                   # last listed strike is 1590
    e = datetime.fromtimestamp(exp_ms(5) / 1000, IST).strftime("%Y-%m-%d")
    p.extra = [{"instrument_type": o, "instrument_key": f"NSE_FNO|NEW-{k}-{o}", "expiry": e, "strike_price": k}
               for k in (1600.0, 1610.0) for o in ("CE", "PE")]
    p.contract_calls.clear()
    t._contract_ts.clear()
    t.rebalance()
    check("edge -> live contract fetch (25 stocks / round)", len(p.contract_calls) == 25)
    check("new strikes tracked", any(k.startswith("NSE_FNO|NEW-1600") for k in t.sel))
    t.rebalance()
    check("contract fetch cooldown (no stock twice)", len(set(p.contract_calls)) == len(p.contract_calls) == 50)


def test_detector():
    d = T.Detector(get=lambda k: SET[k])
    t0 = 1_000_000.0
    check("no alert on first tick", d.on_price("A", 10, t0) is None)
    check("no alert on small move", d.on_price("A", 11, t0 + 30) is None)
    ev = d.on_price("A", 12.5, t0 + 60)
    check("PRICE UP >=20% in window", ev and ev["dir"] == "UP" and ev["pct"] == 25.0)
    check("cooldown", d.on_price("A", 13, t0 + 90) is None)
    d.on_price("B", 1.0, t0)
    check("cheap option ignored", d.on_price("B", 1.8, t0 + 30) is None)
    d.on_price("C", 20, t0)
    check("move outside window ignored", d.on_price("C", 26, t0 + 6 * 60) is None)
    d.on_price("D", 50, t0)
    check("PRICE DOWN detected", (d.on_price("D", 38, t0 + 60) or {}).get("dir") == "DOWN")
    d.on_oi("E", 100000, t0, 500)
    check("small OI change ignored", d.on_oi("E", 110000, t0 + 60, 500) is None)
    ev = d.on_oi("E", 150000, t0 + 120, 500)
    check("OI build-up detected", ev and ev["kind"] == "OI" and ev["pct"] == 50.0)

    # monotonic window == brute force on random data
    rnd = random.Random(7)
    w, raw = T._Win(), []
    t = last = t0
    ok = True
    for _ in range(3000):
        t += rnd.choice([0.2, 0.5, 1, 3, 20])
        v = rnd.uniform(1, 100)
        w.push(t, v, 300)
        at = last if raw and t - last < 1 else t        # thinned timestamp
        last = at
        raw.append((at, v))
        cut = at - 300
        live = [x for x in raw if x[0] >= cut]
        ok &= abs(w.mn[0][1] - min(x[1] for x in live)) < 1e-9 and abs(w.mx[0][1] - max(x[1] for x in live)) < 1e-9
    check("O(1) window matches brute force (3000 random ticks)", ok)


def test_volume_burst():
    d = T.Detector(get=lambda k: SET[k])
    open_ts = T.session_open_ts(time.time())
    t, vol = open_ts, 0
    fired = None
    for i in range(1, 61):                    # first hour from 09:15: steady 100 lots / min
        vol += 100 * 500
        check_none = d.on_volume("V", vol, t + i * 60, 500)
        assert check_none is None, "steady phase must not alert"
    for i in range(1, 6):                     # burst: 2,000 lots / min
        vol += 2000 * 500
        fired = d.on_volume("V", vol, t + 3600 + i * 60, 500) or fired
    check("VOLUME burst vs day pace", fired and fired["kind"] == "VOLUME" and fired["pct"] >= 5, str(fired and fired["pct"]))
    d2 = T.Detector(get=lambda k: SET[k])
    vol = 0
    quiet = None
    for i in range(1, 300):                   # a whole steady session
        vol += 100 * 500
        quiet = d2.on_volume("W", vol, t + i * 60, 500) or quiet
    check("steady volume -> no alert", quiet is None)


def test_alerts_news_match():
    t, p, n = make()
    t.rebalance()
    keys = [k for k, m in t.sel.items() if m["symbol"] == "STK3" and m["opt"] == "CE"][:2]
    now = time.time()
    n.items["STK3"] = [{"source": "NSE", "ts": now - 600, "title": "Outcome of Board Meeting", "id": "x"}]
    for k in keys:
        t.on_data(k, {"ltp": 10}, now - 120)
        t.on_data(k, {"ltp": 13}, now)
    t._drain_events()
    a = [x for x in t.alerts if x["symbol"] == "STK3"]
    check("one alert per stock (strikes merged)", len(a) == 1 and len(a[0]["legs"]) == 2)
    check("NEWS-MATCH when news precedes move", a[0]["status"] == "NEWS-MATCH")
    key = [k for k, m in t.sel.items() if m["symbol"] == "STK7"][0]
    t.on_data(key, {"ltp": 10}, now - 60)
    t.on_data(key, {"ltp": 15}, now)
    t._drain_events()
    b = [x for x in t.alerts if x["symbol"] == "STK7"][0]
    check("UNEXPLAINED when no news", b["status"] == "UNEXPLAINED")
    n.items["STK7"] = [{"source": "Google News", "ts": now + 300, "title": "STK7 wins order", "id": "y"}]
    t.recheck_unexplained(now=now + 400)
    check("upgraded to NEWS-AFTER", b["status"] == "NEWS-AFTER")


def test_rest_merge_summary_ladder():
    t, p, n = make()
    t.rebalance()
    live_k = next(iter(t.live_keys))
    rest_k = next(iter(set(t.sel) - t.live_keys))
    t.on_data(live_k, {"ltp": 50.0})                       # WS tick
    p.q = {live_k: {"ltp": 1.0, "oi": 1000, "volume": 10},
           rest_k: {"ltp": 20.0, "vwap": 19.0, "high": 25.0, "low": 15.0, "oi": 100000, "prev_oi": 80000,
                    "prev_close": 16.0, "volume": 5000, "oi_hi": 120000, "oi_lo": 70000}}
    t.poll_rest()
    check("WS price wins for live strikes", t.latest[live_k]["ltp"] == 50.0 and t.latest[live_k]["oi"] == 1000)
    check("REST fills OI/VWAP/high-low for the rest", t.latest[rest_k]["vwap"] == 19.0)
    m = t.sel[rest_k]
    row = [r for r in t.board(m["symbol"]) if r["key"] == rest_k][0]
    check("ladder: above VWAP, range pos, OI chg, day chg",
          row["above_vwap"] is True and row["range_pos"] == 50 and row["oi_chg"] == 20000 and row["chg_pct"] == 25.0)
    # totals / mapping
    t2, p2, _ = make()
    t2.rebalance()
    sk = {(m["strike"], m["opt"]): k for k, m in t2.sel.items() if m["symbol"] == "STK1"}
    t2.on_data(sk[(1350.0, "CE")], {"oi": 9000, "prev_oi": 4000, "volume": 700})
    t2.on_data(sk[(1300.0, "CE")], {"oi": 1000, "volume": 100})
    t2.on_data(sk[(1250.0, "PE")], {"oi": 18000, "volume": 50})
    s = [x for x in t2.summary() if x["symbol"] == "STK1"][0]
    check("totals: CE/PE OI, PCR, OI chg", s["ce_oi"] == 10000 and s["pe_oi"] == 18000 and s["pcr"] == 1.8 and s["ce_oi_chg"] == 5000)
    check("mapping: resistance / support / max-volume strike",
          s["resistance"] == 1350.0 and s["support"] == 1250.0 and s["max_vol_strike"] == "1350CE")


def test_vwap():
    base = int(datetime(2026, 11, 26, 9, 15, tzinfo=IST).timestamp())
    c = P.vwap_series([{"time": base, "high": 12, "low": 8, "close": 10, "volume": 100},
                       {"time": base + 60, "high": 22, "low": 18, "close": 20, "volume": 300},
                       {"time": base + 86400, "high": 6, "low": 4, "close": 5, "volume": 10}])
    check("VWAP cumulative within day", c[1]["vwap"] == 17.5)
    check("VWAP resets next day", c[2]["vwap"] == 5.0)


# ---------------------------------------------------------------------------
# Dhan
# ---------------------------------------------------------------------------
def full_pkt(sid, ltp=12.5, vol=1000, oi=5000, seg=2):
    body = struct.pack("<BHBIfHIfIIIIIIffff", 8, 162, seg, sid, ltp, 75, 1764140000, ltp - 0.5, vol, 300, 400,
                       oi, oi + 100, oi - 100, 11.0, 10.0, 14.0, 9.0)
    return body + b"\0" * 100


def test_dhan_packets():
    d = P.DhanProvider(creds={"client_id": "1", "access_token": "x"})
    msg = (full_pkt(101) + struct.pack("<BHBIfI", 6, 16, 2, 102, 33.5, 7000)
           + struct.pack("<BHBII", 5, 12, 2, 103, 4242) + struct.pack("<BHBIfI", 2, 16, 2, 104, 7.25, 1764140000))
    out = dict(d.parse(msg))
    f = out["NSE_FNO|101"]
    check("FULL packet: ltp/vwap/volume/OI/OI hi-lo/OHLC",
          (f["ltp"], f["vwap"], f["volume"], f["oi"], f["oi_hi"], f["oi_lo"], f["open"], f["prev_close"], f["high"], f["low"], f["tbq"], f["tsq"])
          == (12.5, 12.0, 1000, 5000, 5100, 4900, 11.0, 10.0, 14.0, 9.0, 400, 300))
    check("PREV CLOSE packet -> prev OI", out["NSE_FNO|102"] == {"prev_close": 33.5, "prev_oi": 7000})
    check("OI + TICKER packets in the same message", out["NSE_FNO|103"] == {"oi": 4242} and out["NSE_FNO|104"]["ltp"] == 7.25)
    d.parse(struct.pack("<BHBIH", 50, 10, 0, 0, 807))
    check("disconnect 807 -> token expired -> provider stops", d.fatal and "expired" in d.fatal and not d.available())


def test_dhan_split():
    d = P.DhanProvider(creds={"client_id": "1", "access_token": "x"})
    keys = {f"NSE_FNO|{i}" for i in range(25000)}
    r = d.set_subscription(keys)
    sizes = [len(s) for s in d.conn_keys]
    check("25,000 over 5 connections x 5000", r["added"] == 25000 and sizes == [5000] * 5, str(sizes))
    keys2 = (keys - {f"NSE_FNO|{i}" for i in range(300)}) | {f"NSE_FNO|{i}" for i in range(30000, 30300)}
    r = d.set_subscription(keys2)
    check("diff: only changed strikes unsub/sub, still <=5000 each",
          r == {"added": 300, "removed": 300} and max(len(s) for s in d.conn_keys) <= 5000)
    msgs = [json.loads(m) for m in d._msgs(21, sorted(keys)[:250])]
    check("subscribe batches of 100 (RequestCode 21)", [m["InstrumentCount"] for m in msgs] == [100, 100, 50]
          and msgs[0]["RequestCode"] == 21 and msgs[0]["InstrumentList"][0]["ExchangeSegment"] == "NSE_FNO")


def test_dhan_master_csv():
    path = os.path.join(TMP, "dhan.csv")
    cols = ["EXCH_ID", "SEGMENT", "SECURITY_ID", "INSTRUMENT", "UNDERLYING_SECURITY_ID", "UNDERLYING_SYMBOL",
            "SYMBOL_NAME", "DISPLAY_NAME", "LOT_SIZE", "SM_EXPIRY_DATE", "STRIKE_PRICE", "OPTION_TYPE"]
    e = (datetime.now(IST) + timedelta(days=10)).strftime("%Y-%m-%d")
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(cols)
        w.writerow(["NSE", "E", "2885", "EQUITY", "", "RELIANCE", "RELIANCE INDUSTRIES LTD", "Reliance", "1.0", "", "", ""])
        w.writerow(["NSE", "D", "50001", "OPTSTK", "2885", "RELIANCE", "R-CE", "RELIANCE 1300 CALL", "500.0", e, "1300.00000", "CE"])
        w.writerow(["NSE", "D", "50002", "OPTIDX", "13", "NIFTY", "N", "NIFTY", "65.0", e, "26000", "CE"])
        w.writerow(["BSE", "D", "60001", "OPTSTK", "500325", "RELIANCE", "R", "R", "500.0", e, "1300", "PE"])
    r = P.DhanProvider(creds={"client_id": "1", "access_token": "x"}).load_rows(path)
    check("Dhan master: NSE OPTSTK only, keys/underlying/name/lot",
          len(r) == 1 and r[0]["key"] == "NSE_FNO|50001" and r[0]["underlying_key"] == "NSE_EQ|2885"
          and r[0]["name"] == "RELIANCE INDUSTRIES LTD" and r[0]["lot"] == 500 and r[0]["strike"] == 1300.0)


def test_dhan_websocket_roundtrip():
    """Real WebSocket: provider connects to a local fake Dhan feed, subscribes, receives FULL packets."""
    import websockets
    got_subs, got_q = [], []
    port_box = {}

    async def handler(ws):
        got_q.append(ws.request.path)
        async for m in ws:
            j = json.loads(m)
            got_subs.append(j)
            if j["RequestCode"] == 21:
                await ws.send(b"".join(full_pkt(int(x["SecurityId"]), ltp=20.0 + i) for i, x in enumerate(j["InstrumentList"][:3])))

    async def serve(ready):
        async with websockets.serve(handler, "127.0.0.1", 0) as srv:
            port_box["p"] = srv.sockets[0].getsockname()[1]
            ready.set()
            await asyncio.sleep(8)

    ready = threading.Event()
    threading.Thread(target=lambda: asyncio.run(serve(ready)), daemon=True).start()
    ready.wait(5)
    d = P.DhanProvider(connections=2, creds={"client_id": "1100", "access_token": "tok"},
                       wss=f"ws://127.0.0.1:{port_box['p']}")
    data = {}
    d.start_feed(lambda k, f, ts: data.__setitem__(k, f), lambda s: None)
    time.sleep(0.3)
    d.set_subscription({f"NSE_FNO|{i}" for i in range(1, 251)})
    for _ in range(50):
        if len(data) >= 6:
            break
        time.sleep(0.1)
    check("WS auth in URL (version=2, token, clientId, authType=2)",
          any("version=2" in q and "token=tok" in q and "clientId=1100" in q and "authType=2" in q for q in got_q))
    check("2 connections opened, 250 strikes subscribed in batches", len(got_q) == 2
          and sum(s["InstrumentCount"] for s in got_subs if s["RequestCode"] == 21) == 250
          and max(s["InstrumentCount"] for s in got_subs) <= 100)
    check("FULL packets parsed from the socket", len(data) >= 6 and all("oi" in f and "vwap" in f for f in data.values()),
          f"({len(data)} strikes)")
    d.set_subscription({f"NSE_FNO|{i}" for i in range(1, 241)})
    time.sleep(0.5)
    unsub = [s for s in got_subs if s["RequestCode"] == 22]
    check("live unsubscribe (RequestCode 22)", sum(s["InstrumentCount"] for s in unsub) == 10)


# ---------------------------------------------------------------------------
DOC_QUOTE = {"data": {"NSE_FNO": {"58992": {
    "average_price": 13.03, "buy_quantity": 41250000, "sell_quantity": 38760000, "last_price": 13.05,
    "last_quantity": 500, "last_trade_time": "13/11/2026 15:29:59", "lower_circuit_limit": 11.75,
    "upper_circuit_limit": 14.34, "net_change": 0.09, "volume": 312450000, "oi": 98456250,
    "ohlc": {"open": 12.96, "high": 13.13, "low": 12.92, "close": 12.96},
    "depth": {"buy": [{"quantity": 125000, "price": 13.04, "orders": 42}, {"quantity": 310000, "price": 13.03, "orders": 88}],
              "sell": [{"quantity": 98000, "price": 13.05, "orders": 31}, {"quantity": 260000, "price": 13.06, "orders": 74}]}}},
    "NSE_EQ": {"14366": {"last_price": 806.5, "average_price": 805.0, "volume": 10, "oi": 0,
                         "ohlc": {"open": 800, "high": 810, "low": 799, "close": 801}}}}, "status": "success"}


class _FakeDhanHttp:
    """Local HTTP server speaking Dhan's POST /marketfeed/quote. `script` = list of status codes to
    return first (e.g. [429] = one rate-limit reply), then 200 with a quote for every requested id."""
    def __init__(self, script=()):
        import http.server
        self.script, self.calls, self.headers = list(script), [], []
        box = self

        class H(http.server.BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                box.calls.append((self.path, body))
                box.headers.append({k.lower(): v for k, v in self.headers.items()})
                code = box.script.pop(0) if box.script else 200
                if code == 200:
                    data = {seg: {str(i): {"last_price": 10.0 + i % 7, "average_price": 10.0, "volume": 100 + i,
                                           "oi": 1000 + i, "ohlc": {"open": 9.0, "high": 11.0, "low": 8.0, "close": 9.5}}
                                  for i in ids} for seg, ids in body.items()}
                    out = json.dumps({"data": data, "status": "success"})
                elif code == 429:
                    out = json.dumps({"status": "failure", "errorType": "RATE_LIMIT_ERROR", "errorCode": "RL001",
                                      "errorMessage": "Too many requests. Please retry after 1 second."})
                else:
                    out = json.dumps({"errorType": "Invalid_Authentication", "errorCode": "DH-901",
                                      "errorMessage": "Client ID or user generated access token is invalid or expired."})
                raw = out.encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        self.srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
        self.url = f"http://127.0.0.1:{self.srv.server_address[1]}"
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()

    def close(self):
        self.srv.shutdown()


def test_dhan_rest():
    """dhan_rest: all instruments over REST full quotes, 0 WebSocket, paced, 429 retry, auth fallback."""
    R = P.DhanRestProvider
    keys = [f"NSE_FNO|{i}" for i in range(1, 2401)] + [f"NSE_EQ|{i}" for i in range(5001, 5101)]
    b = R.batches(keys)
    check("dhan_rest: 2,500 keys -> 3 requests of <= 1,000 instruments, segments kept",
          len(b) == 3 and all(sum(len(v) for v in x.values()) <= 1000 for x in b)
          and sum(len(v) for x in b for v in x.values()) == 2500 and set(b[-1]) == {"NSE_FNO", "NSE_EQ"})
    q = R.parse_quote(DOC_QUOTE)
    f = q["NSE_FNO|58992"]
    check("dhan_rest: Dhan doc full-quote fields -> tracker fields",
          f["ltp"] == 13.05 and f["vwap"] == 13.03 and f["oi"] == 98456250 and f["volume"] == 312450000
          and f["prev_close"] == 12.96 and f["open"] == 12.96 and f["high"] == 13.13 and f["low"] == 12.92
          and f["tbq"] == 41250000 and f["tsq"] == 38760000 and f["ltq"] == 500
          and f["bid"] == 13.04 and f["ask"] == 13.05 and f["bid_qty"] == 125000 and f["ask_qty"] == 98000
          and f["depth_bid_qty"] == 435000 and f["depth_ask_qty"] == 358000
          and datetime.fromtimestamp(f["ltt"], IST).strftime("%d/%m/%Y %H:%M:%S") == "13/11/2026 15:29:59")
    check("dhan_rest: equity quote without depth parsed", q["NSE_EQ|14366"]["ltp"] == 806.5 and "bid" not in q["NSE_EQ|14366"])

    srv = _FakeDhanHttp(script=[429])
    try:
        d = R(per_sec=20, creds={"client_id": "1100", "access_token": "tok"}, api=srv.url)
        got = {}
        d.on_data = lambda k, fl, ts: got.__setitem__(k, fl)
        d.set_subscription(keys)
        n0 = d.cycle()                     # first reply is 429: yield to the other client on this account
        check("dhan_rest: rate limit (429/RL001) -> NO retry, back off 60 s and halve speed (bot on same Dhan id keeps priority)",
              n0 == 0 and d.stats["rate_limited"] == 1 and len(srv.calls) == 1 and d.yielding() and d.per_sec == 10
              and "yielding" in d.status_text() and not d.fatal)
        d.yield_until = 0
        t0 = time.monotonic()
        n = d.cycle()
        dt = time.monotonic() - t0
        check("dhan_rest: one cycle delivers every instrument via on_data",
              n == 2500 and len(got) == 2500 and got["NSE_FNO|7"]["oi"] == 1007 and got["NSE_EQ|5001"]["prev_close"] == 9.5)
        check("dhan_rest: POST /marketfeed/quote with access-token + client-id headers",
              all(c[0] == "/marketfeed/quote" for c in srv.calls)
              and all(h.get("access-token") == "tok" and h.get("client-id") == "1100" for h in srv.headers))
        check("dhan_rest: calls paced (3 calls at 10/s >= 0.15 s)", dt >= 0.15 and len(srv.calls) == 4, f"({dt:.2f} s)")
        check("dhan_rest: status says 0 WebSocket", "0 WebSocket" in d.status_text() and d.limit >= T.HARD_CAP)
    finally:
        srv.close()

    # default pace stays under Dhan's 1 quote call/sec per account
    check("dhan_rest: default pace 0.3 calls/s (leaves 70% of Dhan's 1/s for a bot), full refresh of 25,654 in ~87 s",
          R().per_sec == 0.3 and abs(len(R.batches([f"NSE_FNO|{i}" for i in range(25654)])) / 0.3 - 86.7) < 0.1)

    srv = _FakeDhanHttp(script=[401])
    try:
        d = R(per_sec=20, creds={"client_id": "1100", "access_token": "bad"}, api=srv.url)
        d.set_subscription(keys[:10])
        d.cycle()
        check("dhan_rest: expired token -> provider stops (fatal), not available", bool(d.fatal) and not d.available())
        up = FakeProvider()
        t = T.StockOptionsTracker(None, FakeNews(), detector=T.Detector(get=lambda k: SET[k]),
                                  providers={"dhan_rest": d, "upstox": up}, history=False, context=False, extra=False)
        check("dhan_rest: tracker falls back to Upstox when Dhan REST fails", t.choose_provider() is up)
        cred = os.path.join(TMP, "dhan.json")
        with open(cred, "w", encoding="utf-8") as fh:
            json.dump({"client_id": "1100", "access_token": "old"}, fh)
        old_path, P.DHAN_CRED_PATH = P.DHAN_CRED_PATH, cred
        try:
            d2 = R(per_sec=20, api=srv.url)
            srv.script = [401]
            d2.set_subscription(keys[:10])
            d2.cycle()
            stopped = bool(d2.fatal) and not d2.available()
            with open(cred, "w", encoding="utf-8") as fh:
                json.dump({"client_id": "1100", "access_token": "new"}, fh)
            os.utime(cred, (time.time() + 5, time.time() + 5))
            check("dhan_rest: new token in dhan.json clears the auth stop without a restart",
                  stopped and d2.available() and not d2.fatal and d2.cycle() == 10)
        finally:
            P.DHAN_CRED_PATH = old_path
    finally:
        srv.close()

    # trkAlwaysOn switched off mid-pass (seen on DP545): the cut-short pass is not counted as a
    # "full refresh", and status() says paused at once instead of a stale "polling" text
    srv = _FakeDhanHttp()
    try:
        d = R(per_sec=50, creds={"client_id": "1100", "access_token": "tok"}, api=srv.url)
        d.set_subscription(keys)
        d.cycle()
        full = dict(d.stats)
        calls = {"n": 0}
        def flip():
            calls["n"] += 1
            return calls["n"] <= 1          # active for the first batch only
        d.is_active = flip
        n = d.cycle()
        check("dhan_rest: pass cut short by pause -> not counted as a full refresh",
              n == 1000 and d.stats["cycles"] == full["cycles"] and d.stats["last_cycle_sec"] == full["last_cycle_sec"]
              and d.stats["instruments"] == 2500 and d.state == "idle", f"({n}, {d.stats})")
        t = T.StockOptionsTracker(None, FakeNews(), detector=T.Detector(get=lambda k: SET[k]),
                                  providers={"dhan_rest": d}, history=False, context=False, extra=False)
        t.stats["feed"] = d.status_text()
        old_mw, SET["trkAlwaysOn"] = T.market_window, False
        T.market_window = lambda n=None: False
        try:
            st = t.status()
            check("dhan_rest: status() shows paused right after trkAlwaysOn is turned off",
                  st["active"] is False and st["feed"].startswith("paused"), f"({st['feed']})")
        finally:
            T.market_window, SET["trkAlwaysOn"] = old_mw, True
    finally:
        srv.close()

    # tracker picks dhan_rest on auto and puts all 25,000 strikes + stocks + futures on it
    srv = _FakeDhanHttp()
    try:
        d = R(per_sec=50, creds={"client_id": "1100", "access_token": "tok"}, api=srv.url)
        fp = FakeProvider()
        d.load_rows, d.load_futures, d.spots = fp.load_rows, fp.load_futures, fp.spots
        dws = P.DhanProvider(creds={"client_id": "1100", "access_token": "tok"})
        dws.start_feed = lambda on_data, on_status: None      # offline test: never open a real socket
        t = T.StockOptionsTracker(None, FakeNews(), detector=T.Detector(get=lambda k: SET[k]),
                                  providers={"dhan": dws, "dhan_rest": d, "upstox": FakeProvider()},
                                  history=False, context=False, extra=False)
        check("auto prefers Upstox when token.json works (never competes with a Dhan bot's quote budget)",
              t.choose_provider() is t.providers["upstox"])
        t.providers["upstox"].available = lambda: False
        check("auto without Upstox and without a second Dhan account: never the bot's account (no WS, no REST)",
              t.choose_provider() is t.providers["upstox"] and "dhan" not in t._feeds_started and "dhan_rest" not in t._feeds_started)
        SET["trkProvider"] = "dhan_rest"
        check("dhan_rest only when asked for (0 WebSocket, protects the bot's 5 sockets)",
              t.choose_provider() is d and "dhan" not in t._feeds_started)
        t.u.build(d.load_rows())
        t.u.build_futures(d.load_futures())
        t.rebalance()
        check("dhan_rest: 25,000 strikes + 218 stocks + 436 futures all on REST",
              len(t.sel) == 25000 and len(d.keys) == 25000 + 218 + 436 and t.live_keys == set(t.sel)
              and all(s == "idle" for s in dws.conn_state), f"({len(d.keys)})")
        SET["trkProvider"] = "dhan"
        check("dhan_rest: Dhan WebSocket only when asked explicitly", t.choose_provider() is dws)
    finally:
        SET["trkProvider"] = "auto"
        srv.close()


def test_dhan_pro():
    """Dhan Pro: news with sentiment -> stock + news hub, movers, technical trend, plan-error backoff."""
    import http.server
    from trackers import dhan_pro as DP
    from trackers.news import NewsHub
    seen = []

    class H(http.server.BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def do_POST(self):
            b = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            seen.append((self.path, b, self.headers.get("access-token")))
            code = 200
            if self.path.endswith("/newsheadline"):
                out = {"data": {"latestNews": [
                    {"newsObject": {"overallSentiment": "POSITIVE", "title": "STK1 bags big order", "text": "t"},
                     "category": "COMPANIES", "publishDate": datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S"), "smSymbol": "STK1"},
                    {"newsObject": {"overallSentiment": "NEGATIVE", "title": "NOTFNO falls", "text": ""},
                     "category": "COMPANIES", "publishDate": datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S"), "smSymbol": "NOTFNO"}]}}
            elif self.path.endswith("/marketmovers"):
                out = {"data": [{"securityId": "9", "tradingSymbol": "STK2", "instrument": b["instrument"][0], "ltp": 101.5,
                                 "changePercent": 3.2, "volume": 5000, "openInterest": 70000, "openInterestChangePercent": 12.5}]}
            else:
                if b["securityId"] == "1003":
                    code, out = 400, {"errorCode": "DH-902", "errorMessage": "This API requires a Pro Traders plan."}
                else:
                    out = {"securityId": b["securityId"], "data": {"RSI_14": {"value": 64.2}, "ADX_14": {"value": 28.0},
                                                                    "EMA_20": {"value": 1290.0}, "EMA_50": {"value": 1270.0},
                                                                    "ATR_14": 12.5, "MACD_HIST": {"value": 1.1}}}
            raw = json.dumps(out).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        pro = DP.DhanPro(lambda: {"client_id": "1100", "access_token": "tok"}, api=f"http://127.0.0.1:{srv.server_address[1]}", per_sec=100)
        fp = FakeProvider("dhan_rest", 26000)
        hub = NewsHub()
        t = T.StockOptionsTracker(None, hub, detector=T.Detector(get=lambda k: SET[k]), providers={"upstox": fp},
                                  history=False, context=False, extra=False, pro=pro)
        t.choose_provider()
        t.u.build(fp.load_rows())
        t.u.build_futures(fp.load_futures())
        t.rebalance()
        items = t.pro_news_once()
        check("pro news: sentiment parsed, only F&O stocks kept",
              len(items) == 1 and items[0]["symbol"] == "STK1" and items[0]["sentiment"] == "POSITIVE" and items[0]["sent"] == 1)
        hn = hub.news_for("STK1", "STOCK 1 LIMITED", fetch=False)
        check("pro news: merged into the news hub (alerts see it, with sentiment)",
              any(i["source"] == "Dhan" and i["sentiment"] == "POSITIVE" for i in hn))
        check("pro news: request = 50 latest, client id + token sent",
              seen[0][1].get("limit") == 50 and seen[0][1].get("dhanClientId") == "1100" and seen[0][2] == "tok")
        oe, fe = t.pro_expiries()
        check("pro movers: front option + futures expiry from the tracked universe", bool(oe) and bool(fe), f"({oe}, {fe})")
        n = pro.poll_movers(oe, fe)
        mv = [b for p_, b, _ in seen if p_.endswith("/marketmovers")]
        check("pro movers: 9 lists, expiry on F&O lists, FNO_STOCKS universe on equity",
              n == 9 and len(pro.movers) == 9 and all(b.get("expiry") for b in mv if b["exchangeSegment"] == "NSE_FNO")
              and all(b.get("universe") == "FNO_STOCKS" for b in mv if b["exchangeSegment"] == "NSE_EQ")
              and pro.movers["Options · OI gainers"]["rows"][0]["oi_chg_pct"] == 12.5)
        sids = t.pro_sids()
        check("pro technical: Dhan security ids from the Dhan universe", len(sids) == 218 and sids["STK0"] == "1000")
        sub = {k: sids[k] for k in ("STK0", "STK1", "STK2", "STK3", "STK4")}
        n = pro.poll_technical(sub, {"STK0": 1300.0, "STK1": 1250.0, "STK2": 1280.0}, 15)
        tk = pro.tech["STK0"]
        check("pro technical: indicators parsed ({value} and bare numbers)",
              tk["RSI_14"] == 64.2 and tk["ADX_14"] == 28.0 and tk["ATR_14"] == 12.5 and tk["tf"] == "15")
        check("pro technical: trend label from price vs EMA20/EMA50 + ADX",
              tk["trend"] == "UP" and pro.tech["STK1"]["trend"] == "SIDE" and pro.tech["STK2"]["trend"] == "SIDE"
              and DP.trend_label(1200, {"EMA_20": 1250, "EMA_50": 1290, "ADX_14": 30}) == "DOWN")
        check("pro: plan error (DH-902) reported and paused, not retried every stock",
              n == 3 and "DH-902" in pro.errors.get("technical", "") and "STK4" not in pro.tech
              and pro.backoff.get("technical", 0) > time.monotonic())
        check("pro: status in /api/tracker/status", t.status()["pro"]["news"] == 1 and t.status()["pro"]["technical"] == 3)
        check("pro: off when trkProEnabled is false", (SET.__setitem__("trkProEnabled", False) or not t.pro_on()))
    finally:
        SET["trkProEnabled"] = True
        srv.shutdown()
    check("pro: trend_label edge cases", DP.trend_label(None, {}) is None
          and DP.trend_label(100, {"EMA_20": 99, "EMA_50": 98, "ADX_14": 10}) == "UP (weak)")

    # live reply shapes seen on DP545 (2026-11-28): technical names without the period, EMA as a
    # list per period; news publishDate as a bare date. Both were dropped before.
    live_tech = {"securityId": "2885", "timeframe": "15", "data": {
        "RSI": {"value": 39.80691, "action": "Neutral"}, "ADX": {"value": 10.574911, "action": "Weak Trend"},
        "EMA": [{"period": 20, "value": 1380.6318, "action": "Bearish"}, {"period": 50, "value": 1391.2, "action": "Bearish"}],
        "ATR": {"value": 5.111526, "action": "Volatile"}, "MACD_HIST": {"value": -1.1111647, "action": "Bearish"}}}
    pt = DP.parse_technical(live_tech)
    check("pro technical (live shape): RSI/ADX/ATR without period + EMA list -> RSI_14, EMA_20, EMA_50 ...",
          round(pt["RSI_14"], 2) == 39.81 and round(pt["ADX_14"], 2) == 10.57 and round(pt["ATR_14"], 2) == 5.11
          and round(pt["EMA_20"], 2) == 1380.63 and pt["EMA_50"] == 1391.2 and round(pt["MACD_HIST"], 2) == -1.11, f"({pt})")
    check("pro technical (live shape): trend label works again",
          DP.trend_label(1375.0, {k: round(v, 2) for k, v in pt.items()}) == "DOWN (weak)")
    now = datetime(2026, 11, 28, 17, 5, tzinfo=IST)
    live_news = {"data": {"latestNews": [
        {"newsObject": {"overallSentiment": "positive", "title": "Craftsman to acquire EATA", "text": "x"},
         "category": "COMPANIES", "publishDate": "2026-11-28", "smSymbol": "CRAFTSMAN"},
        {"newsObject": {"overallSentiment": "negative", "title": "Older item", "text": ""},
         "category": "COMPANIES", "publishDate": "2026-11-27", "smSymbol": "CRAFTSMAN"}]}}
    ln = DP.DhanPro.parse_news(live_news, now=now)
    check("pro news (live shape): date-only publishDate kept, lowercase sentiment, today = first seen",
          len(ln) == 2 and ln[0]["sentiment"] == "POSITIVE" and ln[0]["ts"] == now.timestamp()
          and ln[1]["time"].startswith("2026-11-27T15:30") and ln[1]["sent"] == -1, f"({[(x['time'], x['sentiment']) for x in ln]})")
    p2 = DP.DhanPro(lambda: {"client_id": "1", "access_token": "t"})
    today = datetime.now(IST)                          # inside the 36 h keep window whatever day the test runs
    recent = json.loads(json.dumps(live_news))
    recent["data"]["latestNews"][0]["publishDate"] = today.strftime("%Y-%m-%d")
    recent["data"]["latestNews"][1]["publishDate"] = today.strftime("%Y-%m-%d %H:%M:%S")
    p2._post = lambda *a, **k: recent
    p2.poll_news()
    first = {k: v["ts"] for k, v in p2.news.items()}
    time.sleep(0.01)
    p2.poll_news()
    check("pro news (live shape): same headline on the next poll keeps one entry and its first-seen time",
          len(p2.news) == 2 and {k: v["ts"] for k, v in p2.news.items()} == first)


def test_oi_baseline():
    """Previous-day OI comes from the same feed (Dhan), not NSE bhavcopy, so the first tick of the
    day never shows a fake build-up (DP545, 28-11: HDFCBANK Dec FUT Dhan 246,262,250 vs bhavcopy
    235,474,200 = +4.6%)."""
    from trackers.oi_base import OiBaseline

    class FakeHist:                                   # bhavcopy says something different
        loaded_at, status = 1, "fake"

        def contract(self, tok):
            return {"prev_oi": 235_474_200}

    fri_close, fri_noon = datetime(2026, 11, 27, 15, 28, tzinfo=IST), datetime(2026, 11, 27, 12, 0, tzinfo=IST)
    mon = datetime(2026, 11, 30, 9, 16, tzinfo=IST)
    for f in os.listdir(TMP):
        if f.startswith("oi_base_"):
            os.remove(os.path.join(TMP, f))
    t, p, n = make(FakeProvider("dhan_rest", 26000))
    t.hist = FakeHist()
    t.rebalance()
    fk = next(k for k, v in t.fut_meta.items() if v["front"])
    ok, ok2 = sorted(t.sel)[:2]
    t._clock(fri_noon)
    t.on_data(ok2, {"oi": 777, "ltp": 5.0})           # only seen at noon: never a baseline
    t._clock(fri_close)
    t.on_data(fk, {"oi": 246_262_250, "ltp": 861.4})
    t.on_data(ok, {"oi": 1000, "ltp": 10.0})
    check("oi baseline: on the same day the feed's value is not yet a baseline (bhavcopy used)",
          t.prev_oi(fk) == 235_474_200)
    t._clock(mon)
    check("oi baseline: next trading day prev OI = the feed's own close, not bhavcopy",
          t.prev_oi(fk) == 246_262_250 and t.prev_oi(ok) == 1000, f"({t.prev_oi(fk)}, {t.prev_oi(ok)})")
    check("oi baseline: a day the tracker left before the close falls back to bhavcopy",
          t.prev_oi(ok2) == 235_474_200)
    t.on_data(fk, {"oi": 246_300_000, "ltp": 862.0})
    check("oi baseline: today's ticks keep yesterday's close as the baseline", t.prev_oi(fk) == 246_262_250)
    t.save_oib(force=True)
    t2, p2, n2 = make(FakeProvider("dhan_rest", 26000))
    t2.hist = FakeHist()
    t2.oib()
    t2._clock(mon)
    check("oi baseline: saved and reloaded after a restart (per provider file)",
          os.path.exists(os.path.join(TMP, "oi_base_dhan_rest.json")) and t2.prev_oi(fk) == 246_262_250
          and t2.status()["oi_base"].get("dhan_rest", 0) >= 3)
    b = OiBaseline(os.path.join(TMP, "x.json"))
    b.record("K", 10, "2026-11-27", True)
    b.record("K", 11, "2026-11-28", False)            # Saturday poll that never reached a close flag
    check("oi baseline: an unfinished later day gives no stale older baseline",
          b.prev("K", "2026-11-30") is None and b.prev("K", "2026-11-28") == 10)


def test_feeder():
    """Feeder.co: F&O headline filter on real headlines, MCP client (SSE, session, token refresh), news hub."""
    import http.server
    from trackers import feeder_news as FN
    from trackers.news import NewsHub
    names = {"ONGC": "OIL AND NATURAL GAS CORP", "TRENT": "TRENT LTD", "SUPREMEIND": "SUPREME INDUSTRIES LTD",
             "M&M": "MAHINDRA & MAHINDRA LTD", "SIEMENS": "SIEMENS LTD", "ITC": "ITC LTD", "LUPIN": "LUPIN LTD",
             "BRITANNIA": "BRITANNIA INDUSTRIES LTD", "ZYDUSLIFE": "ZYDUS LIFESCIENCES LTD", "ADANIGREEN": "ADANI GREEN ENERGY LTD",
             "COFORGE": "COFORGE LIMITED", "TATASTEEL": "TATA STEEL LIMITED", "APLAPOLLO": "APL APOLLO TUBES LTD",
             "BAJAJ-AUTO": "BAJAJ AUTO LIMITED", "GVT&D": "GE VERNOVA T&D INDIA LTD", "LICI": "LIFE INSURA CORP OF INDIA",
             "HDFCBANK": "HDFC BANK LTD", "NTPC": "NTPC LTD", "COALINDIA": "COAL INDIA LTD", "UPL": "UPL LIMITED",
             "SBIN": "STATE BANK OF INDIA", "BOSCHLTD": "BOSCH LIMITED", "ETERNAL": "ETERNAL LIMITED",
             "MOTHERSON": "SAMVARDHANA MOTHERSON INTERNATIONAL LTD", "ENRIN": "SIEMENS ENERGY INDIA LTD"}
    f = FN.NewsFilter(names)
    now = datetime.now(IST).strftime("%Y-%m-%dT%H:%M:%S+05:30")
    P = lambda t, i=0: {"uuid": f"u{i}", "title": t, "published": now, "feed_title": "X — plain", "link": "https://x"}
    keep = [("Lupin Shares Jump 4% as Generic Januvia Hits US Market - Equitypandit", ["LUPIN"], "price", 1),
            ("ONGC bags Rs 5,000 crore contract from Reliance - Mint", ["ONGC"], "order", 1),
            ("ITC shares rise after GST cut on cigarettes - Moneycontrol", ["ITC"], "price", None),
            ("Siemens Ltd bags order from Indian Railways - ET", ["SIEMENS"], "order", 1),
            ("HDFC Bank Allots 11.95 Lakh Shares Under ESOP/RSU | Paid-up Capital Rises - PSU Connect", ["HDFCBANK"], "corp", None),
            ("NTPC Green announces 3.3 GWh BESS auction results - Indian Infrastructure Magazine", ["NTPC"], "order", None),
            ("Britannia Industries Q4FY26 & FY26 Results: Sales Up 7.1%, Net Profit Rises 21.6% - scanx", ["BRITANNIA"], "results", 1),
            ("Zydus Lifesciences to acquire Sintetica SA for CHF 190 million - Business Upturn", ["ZYDUSLIFE"], "deal", 0),
            ("Why Bajaj Auto workers are threatening strike at Chakan plant - NewsBytes", ["BAJAJ-AUTO"], "other", -1),
            ("Retail Traders Chase APL Apollo-Tata Steel Swings With Leverage", ["TATASTEEL", "APLAPOLLO"], None, 0),
            ("Meesho, Coforge, LIC, Adani Green Energy shares in focus as MSCI November rejig takes effect", ["COFORGE", "LICI", "ADANIGREEN"], "flows", None)]
    ok = True
    for i, (t, syms, cat, sent) in enumerate(keep):
        it = f.accept(P(t, i))
        good = it is not None and sorted(it["symbols"]) == sorted(syms) and (cat is None or it["category"] == cat) \
            and (sent is None or it["sent"] == sent)
        if not good:
            print("   keep FAIL:", t, it and (it["symbols"], it["category"], it["sent"]))
        ok = ok and good
    check("feeder filter: real F&O headlines kept with right stock / category / sentiment", ok, f"({len(keep)})")
    drop = [("mickey-arthur-criticizes-babar-azam-batting-2019-trent-bridge-innings Archives - TV ONE USA", "no F&O stock in headline"),
            ("Supreme Court Urges High Courts To Ensure Timely Uploading Of Judgments/Orders", "no F&O stock in headline"),
            ("Ospree Duty Free launches India's first M&M's Experience at Mumbai airport - ET Retail", "no F&O stock in headline"),
            ("Siemens stock gains 1.41% to EUR 256.15 before Xetra - ad-hoc-news.de", "foreign listing"),
            ("How Investors Are Reacting To GE Vernova (GEV) Raised Outlook And Buyback - Simply Wall St", "no F&O stock in headline"),
            ("Midcap Segment Shines with 0.98% Gain Led by ITC Hotels; Coforge Lags - MarketsMojo", "market-wide summary"),
            ("Adani Green Energy Ltd (541450)", "name-only filing"),
            ("[코]딥커머스 분기보고서(일반법인)(2026.09)", "non-English"),
            ("Lupin Shares Jump 4% as Generic Januvia Hits US Market - Another Site", "duplicate"),
            # live misses on DP545, 30-11-2026: the customer of someone else's order, other meanings, notices
            ("ABS Marine Services Secures Rs 120.14 Crore Charter Contract for PSV 'Emerald' from ONGC - The Blunt Times",
             "customer of another company's order"),
            ("BEML Wins ₹320 Crore Coal India Order, Mining Dumper Deal Includes Maintenance - Free Press Journal",
             "customer of another company's order"),
            ("Jindal Group Shares Jump 16% After Winning Two 3-Year ONGC Contracts - FlipItMoney", "customer of another company's order"),
            ("GST Alert: Last Day to Submit Feedback on Proposed GST Liability & ITC Amendment Mechanism", "other meaning of the name"),
            ("Lupin, Das Boot scribe to adapt Tim Leach Icelandic novel for ACT4 - C21media", "other meaning of the name"),
            ("Siemens appoints Faisal Kazi - Utilities Middle East", "other meaning of the name"),
            ("Siemens Energy surges 8%, up 5th straight day; brokerages remain upbeat", "other meaning of the name"),
            ("Lightweight E-Bike: Centurion Speeddrive R1000 with Bosch SX - Basic Tutorials", "other meaning of the name"),
            ("Nagpur Cops Pose as Zomato Delivery Boys to Bust ₹2.87-Cr Cyber Fraud - Nagpur Today", "other meaning of the name"),
            ("Vladyslav Babohlo addresses Ihor Krasnopir after serious UPL injury - 112.ua", "no F&O stock in headline"),
            ("SBI Rajbhasha Adhikari Recruitment 2026 Out, Apply Online for 21 Posts Till 20 Dec - Career Power", "notice (jobs / holidays)"),
            ("Banks to remain closed for 17 days in December 2026: Full state-wise list of SBI, HDFC, ICICI branch closures",
             "notice (jobs / holidays)"),
            ("Samvardhana Motherson International Ltd (731355)", "name-only filing")]
    bad = []
    for i, (t, why) in enumerate(drop):
        before = f.stats[why]
        if f.accept(P(t, 100 + i)) is not None or f.stats[why] != before + 1:
            bad.append(t[:50])
    check("feeder filter: cricket / Supreme Court / M&M's / Siemens AG / GE Vernova US / market wrap / name-only / Korean / dup dropped",
          not bad, str(bad))
    check("feeder filter: duplicate counted on the kept story", f.seen[FN._norm(keep[0][0])]["copies"] == 2)
    n0 = dict(f.stats)
    check("feeder filter: same post re-read by an overlapping poll is ignored (not a new copy)",
          f.accept(P(keep[0][0], 0)) is None and dict(f.stats) == n0 and f.seen[FN._norm(keep[0][0])]["copies"] == 2)

    # ---- fake Feeder MCP server: 401 -> refresh, session id, SSE tool result ----
    kt = lambda sym: next(k[0] for k in keep if k[1] == [sym])
    box = {"tok": "new", "calls": [], "posts": [P(kt("LUPIN"), 1), P("Trent Bridge stadium news", 2), P(kt("BRITANNIA"), 3)]}

    class H(http.server.BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def _send(self, code, body, ctype="application/json", hdr=None):
            raw = body.encode()
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            for k, v in (hdr or {}).items():
                self.send_header(k, v)
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_POST(self):
            raw = self.rfile.read(int(self.headers["Content-Length"]))
            if self.path == "/token":
                form = dict(x.split("=", 1) for x in raw.decode().split("&"))
                box["refreshed"] = form.get("grant_type") == "refresh_token" and form.get("refresh_token") == "r1"
                return self._send(200, json.dumps({"access_token": "new", "refresh_token": "r2", "expires_in": 3600}))
            if self.headers.get("Authorization") != "Bearer " + box["tok"]:
                return self._send(401, '{"error":"invalid_token"}')
            j_ = json.loads(raw)
            box["calls"].append((j_["method"], self.headers.get("Mcp-Session-Id")))
            if j_["method"] == "initialize":
                return self._send(200, json.dumps({"jsonrpc": "2.0", "id": j_["id"], "result": {"protocolVersion": "2025-06-18"}}),
                                  hdr={"Mcp-Session-Id": "S1"})
            if "id" not in j_:
                return self._send(202, "")
            txt = json.dumps({"posts": box["posts"]})
            res = {"jsonrpc": "2.0", "id": j_["id"], "result": {"content": [{"type": "text", "text": txt}]}}
            return self._send(200, "event: message\ndata: " + json.dumps(res) + "\n\n", "text/event-stream")

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{srv.server_address[1]}"
    cred = os.path.join(TMP, "feeder.json")
    with open(cred, "w", encoding="utf-8") as fh:
        json.dump({"access_token": "old", "refresh_token": "r1", "client_id": "c1"}, fh)
    try:
        cl = FN.FeederClient(cred, url=url + "/mcp", token_url=url + "/token")
        fn = FN.FeederNews(cred, stocks=names, client=cl)
        kept = fn.poll()
        saved = json.load(open(cred, encoding="utf-8"))
        check("feeder MCP: expired token refreshed and saved (no restart, no re-login)",
              box.get("refreshed") and saved["access_token"] == "new" and saved["refresh_token"] == "r2")
        check("feeder MCP: initialize -> session id reused -> tools/call get_posts (SSE reply parsed)",
              [m for m, _ in box["calls"]][:3] == ["initialize", "notifications/initialized", "tools/call"]
              and box["calls"][-1][1] == "S1" and fn.polls == 1 and not fn.error)
        check("feeder: poll keeps only F&O headlines", sorted(i["symbol"] for i in kept) == ["BRITANNIA", "LUPIN"], str([i["symbol"] for i in kept]))
        hub = NewsHub()
        fp = FakeProvider()
        t = T.StockOptionsTracker(None, hub, detector=T.Detector(get=lambda k: SET[k]), providers={"upstox": fp},
                                  history=False, context=False, extra=False, pro=False, feeder=fn)
        t.u.build([dict(r, symbol="LUPIN", name="LUPIN LTD") for r in fp.load_rows()[:120]])
        fn.filter.seen.clear()
        box["posts"].append(P("Lupin gets USFDA approval for generic drug - ET", 4))
        t.feeder_once()
        hn = hub.news_for("LUPIN", "LUPIN LTD", fetch=False)
        check("feeder: kept news reaches the alert news hub (with category + sentiment)",
              any(i["source"].startswith("Feeder") and i["category"] == "fda" and i["sent"] == 1 for i in hn), f"({len(hn)})")
        check("feeder: status for the dashboard", t.status()["feeder"]["available"] and t.status()["feeder"]["stats"]["kept"] >= 3)
    finally:
        srv.shutdown()
    pages = {0: [{"uuid": f"n{i}"} for i in range(100)], 100: [{"uuid": f"k{i}"} for i in range(100)], 200: [{"uuid": "never"}] * 100}
    stub = FN.FeederClient(os.path.join(TMP, "none.json"))
    asked = []
    stub.call = lambda tool, a: (asked.append(a["offset"]) or {"posts": pages[a["offset"]]})
    got = stub.latest({f"k{i}" for i in range(100)})
    check("feeder: pages newest-first by arrival, stops at the first all-known page (late Google News items not missed)",
          asked == [0, 100] and len(got) == 200)
    check("feeder: no feeder.json -> off, no error", not FN.FeederNews(os.path.join(TMP, "none.json")).available())


def test_results():
    """Quarterly results from NSE XBRL filings: parse, F&O match, QoQ / YoY, revisions, news hub."""
    from trackers import results as RS

    def xbrl(sym, start, end, rev, pat, eps, nature="Consolidated", life=False):
        rv = f'<in-capmkt:NetPremiumIncome contextRef="OneD">{rev}</in-capmkt:NetPremiumIncome>' if life else \
             f'<in-bse-fin:RevenueFromOperations contextRef="OneD" unitRef="INR">{rev}</in-bse-fin:RevenueFromOperations>'
        pt = f'<in-capmkt:ProfitLossAfterTaxAndExtraordinaryItems contextRef="OneD">{pat}</in-capmkt:ProfitLossAfterTaxAndExtraordinaryItems>' if life else \
             f'<in-bse-fin:ProfitLossForPeriod contextRef="OneD" unitRef="INR">{pat}</in-bse-fin:ProfitLossForPeriod>'
        return (f'<x><in-bse-fin:Symbol contextRef="OneD">{sym}</in-bse-fin:Symbol>'
                f'<in-bse-fin:NameOfTheCompany contextRef="OneD">X LTD</in-bse-fin:NameOfTheCompany>'
                f'<in-bse-fin:NatureOfReportStandaloneConsolidated contextRef="OneD">{nature}</in-bse-fin:NatureOfReportStandaloneConsolidated>'
                f'<in-bse-fin:DateOfStartOfReportingPeriod contextRef="OneD">{start}</in-bse-fin:DateOfStartOfReportingPeriod>'
                f'<in-bse-fin:DateOfEndOfReportingPeriod contextRef="OneD">{end}</in-bse-fin:DateOfEndOfReportingPeriod>'
                f'<in-bse-fin:DateOfStartOfReportingPeriod contextRef="FourD">2026-04-01</in-bse-fin:DateOfStartOfReportingPeriod>'
                f'{rv}{pt}<in-bse-fin:BasicEarningsLossPerShareFromContinuingAndDiscontinuedOperations contextRef="OneD">{eps}'
                f'</in-bse-fin:BasicEarningsLossPerShareFromContinuingAndDiscontinuedOperations></x>')

    r = RS.parse_xbrl(xbrl("M&amp;M", "2026-07-01", "2026-09-30", 2825479000, 302638000, 25.22))
    check("results: XBRL quarter parsed (symbol unescaped, rupees -> crore)",
          r["symbol"] == "M&M" and r["quarter"] == "Q2 FY27" and r["revenue_cr"] == 282.55 and r["pat_cr"] == 30.26
          and r["eps"] == 25.22 and r["nature"] == "Consolidated", str(r))
    li = RS.parse_xbrl(xbrl("LICI", "2026-07-01", "2026-09-30", 1474331500000, 121147800000, 0, life=True))
    check("results: life insurer tags (net premium, profit after tax)", li["revenue_cr"] == 147433.15 and li["pat_cr"] == 12114.78)
    check("results: a half-year OneD is not a quarter", RS.parse_xbrl(xbrl("X", "2026-04-01", "2026-09-30", 1, 1, 1)) is None)
    check("results: quarter labels follow the Indian FY",
          RS.quarter_label("2026-06-30") == "Q1 FY27" and RS.quarter_label("2026-12-31") == "Q3 FY27" and RS.quarter_label("2027-03-31") == "Q4 FY27")
    check("results: abbreviated broker names match the NSE company name",
          RS.same_company("SUN PHARMACEUTICAL IND L", "Sun Pharmaceutical Industries Limited")
          and RS.same_company("CROMPT GREA CON ELEC LTD", "Crompton Greaves Consumer Electricals Limited")
          and RS.same_company("CENTRAL DEPO SER (I) LTD", "Central Depository Services (India) Limited")
          and RS.same_company("MAHINDRA & MAHINDRA LTD", "Mahindra & Mahindra Limited")
          and not RS.same_company("TATA STEEL LIMITED", "Tata Motors Limited"))
    items = RS.parse_rss('<rss><item><title>Mahindra &amp; Mahindra Limited</title><link>https://a/1.xml</link>'
                         '<pubDate>30-Nov-2026 13:05:47</pubDate></item><item><title>Precot Limited</title><link>https://a/2.xml</link>'
                         '<pubDate>30-Nov-2026 12:00:00</pubDate></item></rss>')
    check("results: NSE RSS items (title, xbrl link, filed time)", len(items) == 2 and items[0][1] == "https://a/1.xml" and items[0][2])

    class Http:
        def __init__(self, pages):
            self.pages, self.got = pages, []

        def get(self, url):
            self.got.append(url)
            body = self.pages[url]

            class R:
                status_code, text = 200, body

                def raise_for_status(self):
                    pass
            return R()

    class Hub:
        def __init__(self):
            self.items = []

        def add_external(self, it):
            self.items.extend(it)
    pages = {"https://a/q1.xml": xbrl("M&amp;M", "2026-04-01", "2026-06-30", 1000e7, 100e7, 8.0),
             "https://a/py.xml": xbrl("M&amp;M", "2025-07-01", "2025-09-30", 900e7, 80e7, 6.4),
             "https://a/q2.xml": xbrl("M&amp;M", "2026-07-01", "2026-09-30", 1100e7, 120e7, 9.6),
             "https://a/q2s.xml": xbrl("M&amp;M", "2026-07-01", "2026-09-30", 700e7, 70e7, 5.0, nature="Standalone"),
             "https://a/other.xml": xbrl("PRECOT", "2026-07-01", "2026-09-30", 1e7, 1e7, 1)}
    http, hub = Http(pages), Hub()
    res = RS.Results(os.path.join(TMP, "res_test.json"), http=http, news=hub)
    names = {"M&M": "MAHINDRA & MAHINDRA LTD", "TCS": "TATA CONSULTANCY SERV LT"}
    now = time.time()
    feed = [("Mahindra & Mahindra Limited", "https://a/py.xml", now - 400 * 86400), ("Mahindra & Mahindra Limited", "https://a/q1.xml", now - 100 * 86400),
            ("Precot Limited", "https://a/other.xml", now), ("Mahindra & Mahindra Limited", "https://a/q2s.xml", now - 60),
            ("Mahindra & Mahindra Limited", "https://a/q2.xml", now - 30)]
    n = res.ingest(feed, names, pause=0)
    row = res.row("M&M")
    check("results: only F&O company filings are read (others skipped by name)", n == 4 and "https://a/other.xml" not in http.got)
    check("results: consolidated preferred; QoQ and YoY against the same report type",
          row["quarter"] == "Q2 FY27" and row["nature"] == "Consolidated" and row["revenue_cr"] == 1100.0
          and row["rev_qoq"] == 10.0 and row["pat_qoq"] == 20.0 and row["rev_yoy"] == 22.2 and row["pat_yoy"] == 50.0
          and row["eps_yoy"] == 50.0 and row["margin_pct"] == 10.9, str(row))
    pages["https://a/q2r.xml"] = xbrl("M&amp;M", "2026-07-01", "2026-09-30", 1110e7, 121e7, 9.7)
    res.ingest([("Mahindra & Mahindra Limited", "https://a/q2r.xml", now)], names, pause=0, live=True)
    check("results: a later revision replaces the quarter; seen files are not read twice",
          res.row("M&M")["revenue_cr"] == 1110.0 and http.got.count("https://a/q2.xml") == 1)
    check("results: no duplicate news for a revision", hub.items == [])
    pages["https://a/q3.xml"] = xbrl("M&amp;M", "2026-10-01", "2026-12-31", 1200e7, 130e7, 10.4)
    res.ingest([("Mahindra & Mahindra Limited", "https://a/q3.xml", now)], names, pause=0, live=True)
    check("results: a new live result goes to the news hub (category results)",
          len(hub.items) == 1 and hub.items[0]["symbol"] == "M&M" and hub.items[0]["category"] == "results"
          and "Q3 FY27" in hub.items[0]["title"])
    res.save()
    res2 = RS.Results(os.path.join(TMP, "res_test.json"), http=http)
    check("results: saved and reloaded", res2.row("M&M")["quarter"] == "Q3 FY27" and "https://a/q2.xml" in res2.seen
          and [r["symbol"] for r in res2.table(names)] == ["M&M"])


def test_news_relevance():
    from trackers.news import is_relevant, clean_name
    check("clean_name drops LIMITED", clean_name("RELIANCE INDUSTRIES LIMITED") == "Reliance Industries")
    check("relevant headline", is_relevant("Reliance shares jump 3%", "RELIANCE", "RELIANCE INDUSTRIES LTD"))
    check("generic headline rejected", not is_relevant("Industries see slow growth", "RELIANCE", "RELIANCE INDUSTRIES LTD"))


def test_speed():
    t, p, n = make(FakeProvider("dhan", 25000))
    t.rebalance()
    keys = list(t.sel)
    rnd = random.Random(1)
    t0 = time.perf_counter()
    now = time.time()
    N = 200_000
    for i in range(N):
        k = keys[i % len(keys)]
        t.on_data(k, {"ltp": 50 + rnd.random(), "oi": 10000 + i % 7, "volume": 1000 + i}, now + i * 0.005)
    dt = time.perf_counter() - t0
    check("throughput >= 20,000 updates/sec", N / dt >= 20000, f"({N / dt:,.0f}/s)")
    t0 = time.perf_counter()
    t.summary()
    t.board(None, 60, "move")
    check("summary + movers over 25,000 strikes < 1 s", time.perf_counter() - t0 < 1.0,
          f"({(time.perf_counter() - t0) * 1000:.0f} ms)")


# ---------------------------------------------------------------------------
# multi-day history (NSE bhavcopy), all-time high/low, trends, IV, unusual, context
# ---------------------------------------------------------------------------
import gzip as _gz
from trackers.history import History, FIELDS
from datetime import date as _date


def fake_hist(days):
    """days: list of (date, rows[tok, sym, exp, strike, opt, high, low, close, prev, oi, choi, vol, undl])"""
    cache = tempfile.mkdtemp()
    for d, rws in days:
        with _gz.open(os.path.join(cache, d.replace("-", "") + ".csv.gz"), "wt", newline="") as f:
            w = csv.writer(f)
            w.writerow(FIELDS)
            for (tok, sym, exp, k, opt, hi, lo, cl, pv, oi, choi, vol, undl) in rws:
                w.writerow([tok, sym, exp, k, opt, lo, hi, lo, cl, pv, oi, choi, vol, undl])
    return cache


def test_history():
    exp = (datetime.now(IST) + timedelta(days=20)).strftime("%Y-%m-%d")
    today = datetime.now(IST).date()
    ds = [(today - timedelta(days=i)).strftime("%Y-%m-%d") for i in (6, 5, 4, 3, 2, 1)]
    days = []
    for i, d in enumerate(ds):         # CE: price up + OI up every day (long buildup), PE: price down + OI up (short buildup)
        days.append((d, [("901", "ABC", exp, 0, "FUT", 0, 0, 1010 + i * 5, 1005 + i * 5, 9000 + i * 1000, 1000, 70, 1000 + i),
                         ("101", "ABC", exp, 100, "CE", 10 + i * 2, 8 + i, 9 + i * 2, 8 + i * 2, 1000 + i * 500, 500, 50, 1000 + i),
                         ("102", "ABC", exp, 100, "PE", 20 - i, 15 - i, 16 - i, 17 - i, 2000 + i * 300, 300, 40, 1000 + i)]))
    days[2][1][1] = ("101", "ABC", exp, 100, "CE", 99, 8, 9 + 4, 8 + 4, 2000, 500, 50, 1002)      # the all-time high day
    h = History(days=30, cache=fake_hist(days), fetch=False).load(today)
    c = h.contract("101")
    check("ALL-TIME HIGH + date from bhavcopy", c["ath"] == 99 and c["ath_d"] == ds[2])
    check("ALL-TIME LOW + listing date", c["atl"] == 8 and c["atl_d"] == ds[0] and c["listed"] == ds[0])
    check("prev OI = last bhavcopy day (fills Upstox gap)", c["prev_oi"] == 1000 + 5 * 500)
    row = [r for r in h.stock_table() if r["symbol"] == "ABC"][0]
    check("multi-day: CE OI up 6 days in a row", row["ce_streak"] == 6)
    check("persistent activity: CE long buildup / PE short buildup every day",
          row["ce_run"] == "LB" and row["ce_run_days"] == 6 and row["pe_run"] == "SB" and row["pe_dom_days"] == 5)
    check("futures history: OI streak, long buildup every day, basis %",
          row["fut_streak"] == 6 and row["fut_run"] == "LB" and row["fut_run_days"] == 6 and row["fut_basis_pct"] is not None)
    sb = h.strike_build("ABC", 5)
    check("strikes where OI was built over 5 days", sb[0]["oi_chg"] == 2500 and sb[0]["opt"] == "CE")

    # NSE re-issues an expired contract's token (seen on DP545: 117144 = IREDA Aug CE, then
    # HDFCBANK Dec 860 CE; 14,811 live contracts lost their history)
    old_exp = (today - timedelta(days=5)).strftime("%Y-%m-%d")
    rd = [(ds[0], [("555", "OLDCO", old_exp, 120, "CE", 50, 40, 45, 44, 9999, 0, 10, 120)]),
          (ds[1], [("555", "OLDCO", old_exp, 120, "CE", 60, 41, 46, 45, 9999, 0, 10, 120)])] + \
         [(d, [("555", "NEWCO", exp, 860, "CE", 30 + i, 24, 25 + i, 25, 6000 + i * 100, 100, 20, 857)])
          for i, d in enumerate(ds[2:])]
    h2 = History(days=30, cache=fake_hist(rd), fetch=False).load(today)
    c2 = h2.contract("555")
    check("history: re-issued NSE token -> new contract keeps its own ATH / listing / prev OI",
          c2 is not None and c2["listed"] == ds[2] and c2["ath"] == 33 and c2["atl"] == 24
          and c2["prev_oi"] == 6300, f"({c2 and {k: c2[k] for k in ('listed', 'ath', 'atl', 'prev_oi')}})")
    return h


def test_history_in_tracker():
    exp = (datetime.now(IST) + timedelta(days=20)).strftime("%Y-%m-%d")
    today = datetime.now(IST).date()
    ds = [(today - timedelta(days=i)).strftime("%Y-%m-%d") for i in (2, 1)]
    t, p, n = make()
    t.rebalance()
    k = next(k for k, m in t.sel.items() if m["symbol"] == "STK0" and m["opt"] == "CE" and m["strike"] == m["atm"])
    tok = k.split("|", 1)[1]
    days = [(d, [(tok, "STK0", exp, 1300, "CE", 40, 20, 30, 28, 100000, 1000, 5000, 1300)]) for d in ds]
    t.hist = History(days=30, cache=fake_hist(days), fetch=False).load(today)
    t.on_data(k, {"ltp": 45.0, "high": 46.0, "low": 30.0, "prev_close": 30.0, "oi": 150000, "volume": 260000})
    t._drain_events()
    r = [x for x in t.board("STK0") if x["key"] == k][0]
    check("ladder: all-time high includes today's new high", r["ath"] == 46.0 and r["ath_d"] == "today" and r["atl"] == 20)
    check("OI chg vs bhavcopy prev OI + live buildup label", r["oi_chg"] == 50000 and r["buildup"] == "LB")
    check("Vol/OI ratio", r["vol_oi"] == 2.6)
    kinds = {a["kind"] for a in t.alerts if a["symbol"] == "STK0"}
    check("ATH-break alert + UNUSUAL (vol >= 2x OI) alert", {"ATH", "UNUSUAL"} <= kinds, str(kinds))
    a = [x for x in t.alerts if x["kind"] == "ATH"][0]
    check("alert carries reason + first-alert-of-day", "ALL-TIME HIGH" in a["reason"] and a["first_alert"]["time"])


def test_trend():
    eng = __import__("trackers.trend", fromlist=["TrendEngine"]).TrendEngine(lambda k: SET[k])
    base = T.session_open_ts(time.time()) + 3600
    bar = SET["trkTrendBarMin"] * 60
    evs = []
    px = [20, 19.5, 19, 18.6, 18.5, 18.4]                       # drift down, swing low 18.4
    px += [19.2, 20.4, 21.8, 23.5, 25.0, 26.4, 27.5]             # one-sided rally, green candles
    px += [27.0, 24.0, 21.0, 20.0, 19.5]                         # collapse
    for i, p in enumerate(px):
        t0 = base + i * bar
        evs += eng.on_price("K", p * 0.99, t0 + 1, vwap=21.0)    # open
        evs += eng.on_price("K", p, t0 + bar - 1, vwap=21.0)     # close (green when rising)
    evs += eng.on_price("K", 19.0, base + len(px) * bar + 1, vwap=21.0)
    st = [e for e in evs if e["phase"] == "START"]
    en = [e for e in evs if e["phase"] == "END"]
    check("TREND START detected (UP)", st and st[0]["trend"]["dir"] == "UP")
    tr = st[0]["trend"]
    check("trend 'started from here' = swing-low candle, confirmed later",
          tr["origin"] <= 18.5 and tr["started_at"] < tr["confirmed_at"], f"(origin {tr['origin']} {tr['started_time']} → {tr['confirmed_time']})")
    check("start reason explains EMA / VWAP / green candles / move",
          all(x in tr["reason_start"] for x in ("EMA5", "VWAP", "green candles", "from the low")))
    check("TREND END with reason, counts, one-sided %", en and en[0]["trend"]["reason_end"] and en[0]["trend"]["green"] >= 3
          and en[0]["trend"]["one_sided_pct"] >= 50 and en[0]["trend"]["best_move_pct"] > 15,
          f"({en and en[0]['trend']['reason_end']})")


def test_trend_saved_and_alerted():
    t, p, n = make()
    t.rebalance()
    k = next(k for k, m in t.sel.items() if m["symbol"] == "STK2" and m["strike"] == m["atm"] and m["opt"] == "CE")
    base = T.session_open_ts(time.time()) + 3600
    bar = SET["trkTrendBarMin"] * 60
    px = [20, 19.5, 19, 18.6, 18.5, 18.4, 19.2, 20.4, 21.8, 23.5, 25.0, 26.4, 27.5, 27.0, 24.0, 21.0, 20.0, 19.5, 19]
    for i, v in enumerate(px):
        t.on_data(k, {"ltp": v * 0.99, "vwap": 21.0}, base + i * bar + 1)
        t.on_data(k, {"ltp": v}, base + i * bar + bar - 1)
    t._drain_events()
    t._save_trends()
    saved = json.load(open(T.TRENDS_PATH))
    check("trend record saved to disk with start/end details",
          saved and saved[-1]["symbol"] == "STK2" and saved[-1]["status"] == "ENDED"
          and saved[-1]["started_time"] and saved[-1]["ended_time"] and saved[-1]["reason_end"])
    ka = [a for a in t.alerts if a["symbol"] == "STK2" and a["kind"] in ("TREND", "TREND_END")]
    check("TREND + TREND_END alerts with reasons", {a["kind"] for a in ka} == {"TREND", "TREND_END"}
          and all(a["reason"] for a in ka))
    check("alert remembers the first alert of the day", ka[-1]["first_alert"]["kind"] in ("TREND", "PRICE"))


def test_iv_greeks_and_spike():
    t, p, n = make()
    t.rebalance()
    k = next(k for k, m in t.sel.items() if m["symbol"] == "STK4" and m["strike"] == m["atm"] and m["opt"] == "CE")
    now = time.time()
    t.on_data(k, {"ltp": 30.0}, now)
    t.compute_greeks(now)
    g = t.greeks.get(k)
    check("IV + greeks computed for live strikes", g and 5 < g["iv"] < 200 and 0 < g["delta"] < 1, str(g))
    t.on_data(k, {"ltp": 60.0}, now + 60)
    t.compute_greeks(now + 60)
    t._drain_events()
    check("IV spike alert", any(a["kind"] == "IV" and a["symbol"] == "STK4" for a in t.alerts))
    # 30-11 audit: IV "moves" on options whose last trade is older than the window are only the spot moving
    k2 = next(k for k, m in t.sel.items() if m["symbol"] == "STK5" and m["strike"] == m["atm"] and m["opt"] == "CE")
    t.on_data(k2, {"ltp": 30.0, "ltt": now - 3600}, now)
    t.compute_greeks(now)
    t.on_data(k2, {"ltp": 60.0, "ltt": now - 3600}, now + 60)
    t.compute_greeks(now + 60)
    t._drain_events()
    check("IV: no alert when the option has not traded inside the window (stale last price)",
          not any(a["kind"] == "IV" and a["symbol"] == "STK5" for a in t.alerts))


def test_premarket():
    """Morning findings: last close, orders since then, 5-day OI big-player entry, ranked watchlist."""
    from trackers import premarket as PM
    tue5 = datetime(2026, 12, 1, 5, 0, tzinfo=IST)
    mon5 = datetime(2026, 11, 30, 5, 0, tzinfo=IST)
    check("premarket: 'since' = previous weekday 15:30 (Monday morning -> Friday)",
          PM.last_close(tue5).strftime("%a %H:%M") == "Mon 15:30" and PM.last_close(mon5).strftime("%a %d") == "Fri 27")
    today = datetime.now(IST).date()
    exp = (datetime.now(IST) + timedelta(days=25)).strftime("%Y-%m-%d")
    ds = [(today - timedelta(days=i)).strftime("%Y-%m-%d") for i in (7, 6, 5, 4, 3, 2, 1)]
    days = []
    for i, d in enumerate(ds):     # AAA: futures OI +8% a day (long build-up), BBB: flat
        days.append((d, [("901", "AAA", exp, 0, "FUT", 0, 0, 100 + i, 99 + i, int(10000 * 1.08 ** i), int(10000 * 1.08 ** i * 0.07), 50, 100 + i),
                         ("101", "AAA", exp, 100, "CE", 5, 4, 5, 4, 1000, 10, 5, 100 + i),
                         ("902", "BBB", exp, 0, "FUT", 0, 0, 50, 50, 5000, 0, 5, 50),
                         ("201", "BBB", exp, 50, "CE", 3, 2, 3, 3, 1000, 0, 5, 50)]))
    hist = History(days=30, cache=fake_hist(days), fetch=False).load(today)
    now = time.time()
    after = PM.last_close(datetime.now(IST)).timestamp()      # news must be after the last close whatever the clock

    class Feeder:
        def list(self, symbol=None, category=None, sentiment=None, since_ts=None, limit=200):
            items = [{"symbol": "CCC", "symbols": ["CCC"], "ts": min(now, after + 2), "title": "CCC bags Rs 500 cr order", "category": "order",
                      "sent": 1, "source": "Feeder", "url": ""},
                     {"symbol": "AAA", "symbols": ["AAA"], "ts": min(now, after + 1), "title": "AAA wins big contract", "category": "order",
                      "sent": 1, "source": "Feeder", "url": ""}]
            return [i for i in items if since_ts is None or i["ts"] >= since_ts]

    class Tr:
        pass
    tr = Tr()
    tr.feeder, tr.pro, tr.results, tr.hist = Feeder(), None, None, hist
    tr.feeder_names = lambda: {"AAA": "AAA LTD", "BBB": "BBB LTD", "CCC": "CCC LTD"}
    rep = PM.build(tr)
    oi = {e["symbol"]: e for e in rep["oi_entry"]}
    check("premarket: 5-day futures OI build-up flagged as a big-player entry (BBB flat: not flagged)",
          "AAA" in oi and "BBB" not in oi and oi["AAA"]["dir"] == "UP" and oi["AAA"]["fut_oi_5d"] >= 15, str(rep["oi_entry"]))
    check("premarket: orders since the last close listed", {n["symbol"] for n in rep["orders"]} >= {"AAA", "CCC"})
    w = {r["symbol"]: r for r in rep["watchlist"]}
    check("premarket: news + OI in the same direction ranks first (✓ same)",
          rep["watchlist"][0]["symbol"] == "AAA" and w["AAA"]["agree"] and w["AAA"]["score"] > w["CCC"]["score"])
    tr.feeder = None
    rep2 = PM.build(tr)
    check("premarket: OI build-up with no news in 5 days = UNEXPLAINED", rep2["oi_entry"][0]["unexplained"])
    p = PM.save(rep, os.path.join(TMP, "pm"))
    check("premarket: saved per day", os.path.exists(p) and json.load(open(p, encoding="utf-8"))["counts"]["oi_entry"] >= 1)
    check("premarket: news on a stock whose OI built before it is marked 🐋→📰", w["AAA"]["pre_news_build"] and not w["CCC"]["pre_news_build"])
    # live: the news lands later in the day -> one PRE_NEWS_OI alert for that stock
    t, _, _ = make()
    t.premarket = rep2
    if os.path.exists(T.ONCE_PATH):
        os.remove(T.ONCE_PATH)
    t._once, t._once_loaded = {}, False
    item = {"symbol": "AAA", "symbols": ["AAA"], "ts": time.time(), "title": "AAA bags order worth Rs 900 cr", "category": "order", "sent": 1}
    n1 = t.pre_news_alerts([item])
    n2 = t.pre_news_alerts([item, dict(item, title="AAA order follow-up")])
    t._drain_events()
    al = [a for a in t.alerts if a["kind"] == "PRE_NEWS_OI"]
    check("live: news on a 'waiting' stock -> one 🐋 OI-before-news alert (not repeated)",
          n1 == 1 and n2 == 0 and len(al) == 1 and al[0]["symbol"] == "AAA" and "BEFORE this news" in al[0]["reason"])


def test_moveboard():
    """'9:15 moves': open 95 -> high 175 tracked from 1-minute candles; paisa options skipped."""
    from trackers import moveboard as MB
    t0 = datetime(2026, 12, 1, 9, 15, tzinfo=IST).timestamp()
    closes = [95 + i * 6 for i in range(14)] + [175 - i * 4 for i in range(5)] + [159 + i for i in range(6)]
    c = {"timestamp": [t0 + 60 * i for i in range(len(closes))], "open": [95] + closes[:-1],
         "high": [x + 0.5 for x in closes], "low": [x - 0.5 for x in closes], "close": closes}
    c["high"] = [x + 0.5 for x in closes]
    c["high"][13] = 176.0                                  # the day's high at 09:28
    s = MB.path_stats(c)
    check("moves: open at 09:15, day high and its time, move from the open",
          s["open"] == 95 and s["open_time"] == "09:15" and s["high"] == 176.0 and s["high_time"] == "09:28"
          and s["now"] == closes[-1] and s["from_open_pct"] == round((closes[-1] - 95) / 95 * 100, 1)
          and s["high_from_open_pct"] == round((176 - 95) / 95 * 100, 1) and len(s["path"]) >= 5, str(s))

    class Pro:
        calls = 0

        def _post(self, feature, path, body):
            Pro.calls += 1
            if path == "/data/marketmovers":
                return {"data": [{"securityId": "1", "tradingSymbol": "AAA-Dec2026-100-CE", "strikePrice": 100, "ltp": 160.0,
                                  "changePercent": 70.0, "volume": 1000},
                                 {"securityId": "2", "tradingSymbol": "BBB-Dec2026-50-PE", "strikePrice": 50, "ltp": 0.85,
                                  "changePercent": 1600.0, "volume": 10}]}
            return {"data": c}
    mb = MB.MoveBoard(Pro(), top=5, min_premium=2.0)
    mb.refresh("2026-12-29")
    check("moves: board rows with the path; paisa options (0.85) skipped",
          [r["stock"] for r in mb.rows] == ["AAA"] and mb.rows[0]["opt"] == "CE" and mb.rows[0]["high"] == 176.0)


def test_archive():
    """Long-term archive: daily files, no duplicates, read back by time, survives a restart."""
    import shutil
    from trackers.archive import Archive
    root = os.path.join(TMP, "arch_test")
    shutil.rmtree(root, ignore_errors=True)
    a = Archive(root)
    t0 = datetime(2026, 11, 28, 22, 0, tzinfo=IST).timestamp()
    items = [{"id": "n1", "ts": t0, "symbol": "AAA", "title": "late night"},
             {"id": "n2", "ts": t0 + 4 * 3600, "symbol": "BBB", "title": "after midnight"}]
    n = a.append("news", items) + a.append("news", items)
    check("archive: one file per day, a repeat is not written twice",
          n == 2 and os.path.exists(os.path.join(root, "news", "2026", "2026-11-28.jsonl"))
          and os.path.exists(os.path.join(root, "news", "2026", "2026-11-29.jsonl")))
    check("archive: read back across midnight by time window", [r["id"] for r in Archive(root).read("news", t0 - 1, t0 + 5 * 3600)] == ["n1", "n2"])
    src = os.path.join(TMP, "bhav_src")
    os.makedirs(src, exist_ok=True)
    open(os.path.join(src, "20261127.csv.gz"), "wb").write(b"x")
    check("archive: bhavcopy copied once, never overwritten", a.copy_files("bhavcopy", src) == 1 and a.copy_files("bhavcopy", src) == 0)
    # tracker: alerts and news go to the archive; the morning report reads it after a restart
    SET["trkArchiveDir"] = os.path.join(TMP, "arch_tracker")
    shutil.rmtree(SET["trkArchiveDir"], ignore_errors=True)
    t, p, n_ = make()
    t.rebalance()
    k = next(iter(t.sel))
    t.handle_event({"kind": "OI", "dir": "UP", "key": k, "from": 1, "to": 2, "pct": 100.0, "ts": time.time()})
    today = datetime.now(IST).strftime("%Y-%m-%d")
    arch_alerts = t.arch().read("alerts", time.time() - 3600)
    check("archive: every alert is kept", len(arch_alerts) == 1 and arch_alerts[0]["kind"] == "OI")
    t._archive("news", [{"id": "f1", "ts": time.time() - 600, "symbol": "STK1", "symbols": ["STK1"],
                         "title": "STK1 bags big order", "category": "order", "sent": 1, "source": "Feeder"}])
    t2, _, _ = make()                       # "restart": empty memory
    t2.feeder, t2.pro = None, None
    t2.feeder_names = lambda: {"STK1": "STOCK 1", "STK2": "STOCK 2"}
    rep = __import__("trackers.premarket", fromlist=["build"]).build(t2)
    check("archive: after a restart the morning report still has the news", any(o["symbol"] == "STK1" for o in rep["orders"]))
    SET["trkArchiveDir"] = ""


def test_second_dhan_account():
    """Prices from the tracker's own Dhan account (5 WebSockets), never the bot's; Pro stays on the main one."""
    import importlib.util
    spec = importlib.util.spec_from_file_location("dhan2_login", os.path.join(os.path.dirname(os.path.abspath(__file__)), "tools", "dhan2_login.py"))
    D2 = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(D2)
    check("dhan2 login: TOTP matches RFC 6238 (SHA1, t=59 -> 287082)", D2.totp("GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ", at=59) == "287082")
    main_p, trk_p = os.path.join(TMP, "main_dhan.json"), os.path.join(TMP, "trk_dhan.json")
    old = P.DHAN_CRED_PATH, P.DHAN_TRACKER_PATH, SET["trkProvider"]
    try:
        P.DHAN_CRED_PATH, P.DHAN_TRACKER_PATH, SET["trkProvider"] = main_p, trk_p, "auto"
        json.dump({"client_id": "1100", "access_token": "bot-token"}, open(main_p, "w"))
        if os.path.exists(trk_p):
            os.remove(trk_p)
        d = P.DhanProvider(); d.start_feed = lambda *a: None
        dr = P.DhanRestProvider(); dr.start_feed = lambda *a: None
        up = FakeProvider(); up.available = lambda: False
        t = T.StockOptionsTracker(None, FakeNews(), detector=T.Detector(get=lambda k: SET[k]),
                                  providers={"dhan": d, "dhan_rest": dr, "upstox": up}, history=False, context=False, extra=False,
                                  pro=False, feeder=False, results=False)
        p0 = t.choose_provider()
        check("no second account: auto never puts prices on the bot's account (no WS, no quotes)", p0 is up and "dhan" not in t._feeds_started)
        json.dump({"client_id": "1100", "access_token": "same"}, open(trk_p, "w"))
        check("second account with the bot's client id is refused", not P.second_account() and t.choose_provider() is up)
        json.dump({"client_id": "2200", "access_token": "trk-token"}, open(trk_p, "w"))
        p1 = t.choose_provider()
        check("second account set up: auto -> Dhan WebSockets on it (all strikes live)",
              P.second_account() and p1 is d and d.creds()["client_id"] == "2200" and d.creds()["access_token"] == "trk-token")
        check("Dhan Pro keeps the main account (Pro plan)", t._dhan_creds()["access_token"] == "bot-token")
    finally:
        P.DHAN_CRED_PATH, P.DHAN_TRACKER_PATH, SET["trkProvider"] = old


def test_botfeed():
    """Option B: prices read from the bot's own Dhan feed on localhost — 0 sockets, 0 quote calls."""
    class R:
        def __init__(self, code, doc):
            self.status_code, self._d = code, doc
        def json(self):
            return self._d
        def raise_for_status(self):
            if self.status_code != 200:
                raise RuntimeError(f"HTTP {self.status_code}")

    class FakeHttp:
        def __init__(self):
            self.up, self.live, self.calls, self.watched = True, True, [], None
        def get(self, url, params=None, **k):
            self.calls.append((url, params))
            if not self.up:
                raise ConnectionError("bot not running")
            if url.endswith("/api/feed/status"):
                return R(200, {"shards": [{"id": i, "connected": self.live, "subscribed": 4200, "cap": 4500} for i in range(5)] if self.live else [],
                              "spare": 2500})
            since = (params or {}).get("since", 0)
            items = [{"securityId": 501, "segment": "NSE_FNO", "ltp": 95.5, "ltt": int(time.time()) + 19800 - 30, "volume": 1200,
                      "oi": 3000, "oiHigh": 3100, "oiLow": 2900, "avgPrice": 94.1, "prevClose": 80, "bid": 95.4,
                      "ask": 95.6, "bidQty": 50, "askQty": 75, "tbq": 900, "tsq": 700},
                     {"securityId": 77, "segment": "NSE_EQ", "ltp": 1520.25},
                     {"segment": "NSE_FNO", "ltp": 1}] if since == 0 else []
            return R(200, {"now": 1764560100500, "items": items})
        def post(self, url, json=None, **k):
            self.watched = json
            return R(200, {"added": len(json["ids"]), "free": 100})

    h = FakeHttp()
    b = P.BotFeedProvider("http://127.0.0.1:3000/", http=h, watch=True)
    check("botfeed: available when the bot answers /api/feed/status", b.available() and b.status_doc["spare"] == 2500)
    q = P.BotFeedProvider.parse(h.get("x/api/feed/snapshot", params={"since": 0}).json())
    f = q.get("NSE_FNO|501") or {}
    check("botfeed: bot fields map to tracker fields (oiHigh->oi_hi, avgPrice->vwap, prevClose->prev_close ...)",
          f.get("ltp") == 95.5 and f.get("oi_hi") == 3100 and f.get("oi_lo") == 2900 and f.get("vwap") == 94.1
          and f.get("prev_close") == 80 and f.get("bid_qty") == 50 and f.get("tsq") == 700 and len(q) == 2)
    got = []
    b.on_data = lambda k, f, ts: got.append(k)
    n1 = b.poll_once()
    n2 = b.poll_once()
    check("botfeed: incremental snapshots (since=<bot now>) push ticks to the tracker",
          n1 == 2 and n2 == 0 and "NSE_FNO|501" in got and h.calls[-1][1]["since"] == 1764560100500)
    check("botfeed: Dhan LTT (+5:30 shifted) turned into real time, so the stale-price IV guard works",
          abs(b.last["NSE_FNO|501"]["ltt"] - (time.time() - 30)) < 5 and P.BotFeedProvider.fix_ltt(1764560100, now=1764560200) == 1764560100)
    check("botfeed: underlying spot from the bot's last tick, never a quote call",
          b.spots(["NSE_EQ|77", "NSE_EQ|99"]) == {"NSE_EQ|77": 1520.25} and b.poll(["NSE_FNO|501"]) == {})
    b.rank = lambda k: {"NSE_FNO|502": 0}.get(k, 1)
    b.set_subscription({"NSE_FNO|501", "NSE_FNO|502", "NSE_EQ|77"})
    check("botfeed watch: only F&O ids sent, into the bot's free slots",
          h.watched["segment"] == "NSE_FNO" and h.watched["ids"] == [502, 501])
    calls = len([c for c in h.calls if c[0].endswith("status")])
    b.set_subscription({"NSE_FNO|503"})
    check("botfeed watch: throttled (not every rebalance)", sorted(h.watched["ids"]) == [501, 502])
    check("botfeed: status cached (no status call per tick)", b.available() and len([c for c in h.calls if c[0].endswith("status")]) == calls)
    b.keys = {"NSE_FNO|501", "NSE_FNO|999"}
    check("botfeed: coverage shown in status", "1/2" in b.status_text() and "0 own sockets" in b.status_text())
    b._t_watch = 0
    b.set_subscription({f"NSE_FNO|{i}" for i in range(1, 12001)})
    check("botfeed watch: at most 10,000 extras (the bot's cap)", len(h.watched["ids"]) == 10000)
    flag = {"on": True}
    b.watch = lambda: flag["on"]
    b._watch_was = True
    flag["on"] = False
    b.sync_watch()
    check("botfeed watch switched OFF (setting, no restart): empty list sent at once -> bot drops our extras",
          h.watched == {"segment": "NSE_FNO", "ids": []} and b.stats["watch_on"] is False)
    h.watched = "untouched"
    b.sync_watch()
    check("botfeed watch OFF: nothing re-sent while it stays off", h.watched == "untouched")
    flag["on"] = True
    b.sync_watch()
    check("botfeed watch back ON: full list sent at once (not after 170 s)", isinstance(h.watched, dict) and len(h.watched["ids"]) == 10000)
    h.live, b._ok_t = False, 0
    check("botfeed: bot up but its feed not started (before the session) -> not used", not b.available())

    old = SET["trkProvider"]
    try:
        SET["trkProvider"] = "auto"
        up = FakeProvider(); up.available = lambda: True
        d = P.DhanProvider(creds={"client_id": "1100", "access_token": "x"}); d.start_feed = lambda *a: None
        h2 = FakeHttp()
        bf = P.BotFeedProvider(http=h2); bf.start_feed = lambda *a: None
        t = T.StockOptionsTracker(None, FakeNews(), detector=T.Detector(get=lambda k: SET[k]),
                                  providers={"dhan": d, "upstox": up, "botfeed": bf}, history=False, context=False,
                                  extra=False, pro=False, feeder=False, results=False)
        check("auto: bot feed preferred over Upstox when the bot is up (no Dhan WS on the bot's id)",
              t.choose_provider() is bf and "dhan" not in t._feeds_started)
        h2.up = False
        bf._ok_t = 0
        check("auto: bot down -> falls back (Upstox), still no Dhan WS", t.choose_provider() is up and "dhan" not in t._feeds_started)
        SET["trkProvider"] = "botfeed"
        bf._ok_t = 0
        check("explicit botfeed while the bot is down: stays on botfeed (shows 'not connected', no other feed)",
              t.choose_provider() is bf)
    finally:
        SET["trkProvider"] = old


def test_bse_filings():
    """BSE announcements RSS -> F&O symbol via ISIN -> news hub / archive; routine and empty filings dropped."""
    from trackers import bse_news as B
    master = os.path.join(TMP, "bse_master.csv")
    with open(master, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["EXCH_ID", "SEGMENT", "SECURITY_ID", "ISIN", "INSTRUMENT", "UNDERLYING_SECURITY_ID", "UNDERLYING_SYMBOL",
                    "SYMBOL_NAME", "DISPLAY_NAME", "INSTRUMENT_TYPE", "SERIES"])
        w.writerow(["BSE", "E", "500325", "INE002A01018", "EQUITY", "", "RELIANCE", "RELIANCE INDUSTRIES LTD.", "", "ES", "A"])
        w.writerow(["NSE", "E", "2885", "INE002A01018", "EQUITY", "", "RELIANCE", "RELIANCE INDUSTRIES LTD", "", "ES", "EQ"])
        w.writerow(["BSE", "E", "532540", "INE467B01029", "EQUITY", "", "TCS", "TCS LTD", "", "ES", "A"])
        w.writerow(["NSE", "E", "11536", "INE467B01029", "EQUITY", "", "TCS", "TCS LTD", "", "ES", "EQ"])
        w.writerow(["BSE", "E", "999999", "INE999Z01010", "EQUITY", "", "SMALLCO", "SMALL CO LTD", "", "ES", "X"])
    rss = b"""<?xml version="1.0"?><rss><channel>
<item><title>Reliance Industries Ltd (500325)</title><link>https://www.bseindia.com/xml-data/corpfiling/AttachLive/aaa-111.pdf</link>
<scripcode>500325</scripcode><description>Reliance bags order worth Rs 2,000 crore from NTPC</description><pubDate>01-Dec-2026 16:20:00</pubDate></item>
<item><title>Reliance Industries Ltd (500325)</title><link>https://www.bseindia.com/xml-data/corpfiling/AttachLive/bbb-222.pdf</link>
<scripcode>500325</scripcode><description>Closure of Trading Window</description><pubDate>01-Dec-2026 16:10:00</pubDate></item>
<item><title>TCS Ltd (532540)</title><link>https://www.bseindia.com/xml-data/corpfiling/AttachLive/ccc-333.pdf</link>
<scripcode>532540</scripcode><description>Please refer the enclosed file</description><pubDate>01-Dec-2026 16:05:00</pubDate></item>
<item><title>Small Co Ltd (999999)</title><link>https://www.bseindia.com/xml-data/corpfiling/AttachLive/ddd-444.pdf</link>
<scripcode>999999</scripcode><description>Small Co wins order</description><pubDate>01-Dec-2026 16:00:00</pubDate></item>
</channel></rss>"""

    class R:
        content = rss
        def raise_for_status(self):
            pass

    class H:
        def get(self, url, **k):
            return R()

    m = B.isin_map(master, {"RELIANCE", "TCS"})
    check("bse: scrip code -> NSE symbol through the ISIN (F&O only)", m == {"500325": "RELIANCE", "532540": "TCS"}, str(m))
    b = B.BseNews(master, http=H())
    items = b.poll({"RELIANCE", "TCS"})
    check("bse: order filing kept with time, PDF link and symbol; trading window / 'enclosed file' / non-F&O dropped",
          len(items) == 1 and items[0]["symbol"] == "RELIANCE" and items[0]["source"] == "BSE"
          and items[0]["url"].endswith("aaa-111.pdf") and items[0]["time"].startswith("2026-12-01T16:20"), str(items))
    check("bse: next poll returns only new filings", b.poll({"RELIANCE", "TCS"}) == [])

    t, p, n = make()
    t.bse = B.BseNews(master, http=H())
    t.feeder_names = lambda: {"RELIANCE": "RELIANCE INDUSTRIES", "TCS": "TCS"}
    stored = []
    t.news.add_filings = lambda items: stored.extend(items)
    got = t.bse_once()
    check("bse in tracker: filing tagged 'order' and handed to the news hub", got and got[0]["category"] == "order"
          and stored and stored[0]["id"] == got[0]["id"], str(got))


def test_alert_audit_fixes():
    """30-11 audit of 2,000 live alerts: start-up burst, '?' symbol, repeated once-a-day alerts."""
    t, p, n = make()
    t.rebalance()
    k = next(k for k, m in t.sel.items() if m["symbol"] == "STK3")
    now = time.time()
    ev = {"kind": "PRICE", "dir": "UP", "key": k, "from": 3.95, "to": 5.2, "pct": 31.6, "ts": now}
    t._warm_until = now + 300
    check("warm-up: live-data alerts held right after the feed starts", t.handle_event(dict(ev)) is None
          and t.stats.get("warmup_held") == 1 and not t.alerts)
    t._warm_until = 0
    meta = dict(t.sel[k])
    del t.sel[k]                                           # re-centred away before the event was handled
    a = t.handle_event(dict(ev, symbol=meta["symbol"], meta=meta))
    check("alert keeps its stock + strike after a re-centre (no '?' symbol)",
          a and a["symbol"] == "STK3" and a["legs"][0]["strike"] == meta["strike"] and a["legs"][0]["opt"] == meta["opt"])
    check("event with no stock at all is dropped, not shown as '?'",
          t.handle_event(dict(ev, key="NSE_FNO|UNKNOWN", kind="OI")) is None and t.stats.get("no_symbol_dropped") == 1)
    if os.path.exists(T.ONCE_PATH):
        os.remove(T.ONCE_PATH)
    first = t._once_today("FII:2026-11-27")
    t2, _, _ = make()
    check("once-a-day alerts are remembered across a restart (FII fired twice on 30-11)",
          first and not t2._once_today("FII:2026-11-27") and t2._once_today("BAN:STK5"))
    check("once-a-day: (symbol, kind) tuple keys are saved too", t2._once_today(("STK5", "MWPL"))
          and not t2._once_today(("STK5", "MWPL")) and "save" not in t2.stats["errors"])


def test_depth_and_context():
    d = P.DhanProvider(creds={"client_id": "1", "access_token": "x"})
    depth = b"".join(struct.pack("<IIHHff", 100 * (i + 1), 50 * (i + 1), 3, 2, 10.0 - i * 0.05, 10.1 + i * 0.05) for i in range(5))
    body = struct.pack("<BHBIfHIfIIIIIIffff", 8, 162, 2, 7, 10.1, 75, 1, 10.0, 1000, 300, 400, 5000, 5100, 4900, 9.5, 9.0, 10.5, 9.2)
    f = dict(d.parse(body + depth))["NSE_FNO|7"]
    check("Dhan depth: bid/ask + 5-level qty", f["bid"] == 10.0 and f["ask"] == 10.1 and f["depth_bid_qty"] == 1500)
    t, p, n = make()
    t.rebalance()
    k = next(iter(t.live_keys))
    t.on_data(k, {"ltp": 10.1, "bid": 10.0, "ask": 10.1, "tbq": 600, "tsq": 400})
    r = [x for x in t.board(t.sel[k]["symbol"]) if x["key"] == k][0]
    check("spread %, aggressor BUY, buy-pressure %", r["spread_pct"] == 1.0 and r["aggressor"] == "BUY" and r["buy_pct"] == 60)
    from trackers.nse_context import NseContext
    c = NseContext()
    c.ban, c.ban_date = {"STK5"}, "27-NOV-2026"
    c.mwpl = {"STK5": {"pct": 97.0, "chg": 2.0, "limit_next": "No Fresh Positions"},
              "STK6": {"pct": 91.0, "chg": 4.5, "limit_next": "123"}}
    c.events = {"STK6": [{"date": (datetime.now(IST) + timedelta(days=2)).strftime("%d-%b-%Y"), "purpose": "Financial Results", "desc": ""}]}
    t.ctx = c
    t.context_alerts()
    kinds = {(a["symbol"], a["kind"]) for a in t.alerts}
    check("BAN + MWPL>=90% context alerts", ("STK5", "BAN") in kinds and ("STK6", "MWPL") in kinds)
    s6 = [x for x in t.summary() if x["symbol"] == "STK6"][0]
    check("summary carries MWPL % + upcoming event", s6["mwpl_pct"] == 91.0 and s6["event"]["days"] == 2)


def test_stock_signals():
    t, p, n = make()
    t.rebalance()
    now = T.session_open_ts(time.time()) + 3 * 3600
    keys = {(m["strike"], m["opt"]): k for k, m in t.sel.items() if m["symbol"] == "STK8" and m["front"]}
    atm = t.sel[keys[(1300.0, "CE")]]["atm"]
    def load(res, sup, ce_mult, straddle):
        for (k_, o), key in keys.items():
            oi = 1000
            if o == "CE" and k_ == res: oi = 50000
            if o == "PE" and k_ == sup: oi = 40000 * ce_mult
            t.on_data(key, {"oi": oi, "ltp": (straddle / 2 if k_ == atm else 5.0)}, now)
    load(1350.0, 1250.0, 1, 40.0); t.stock_signals(now)
    load(1400.0, 1250.0, 1, 40.0); t.stock_signals(now + 30)        # first sighting of the new wall
    load(1400.0, 1250.0, 3, 52.0); t.stock_signals(now + 60)        # holds -> shift; PCR up; straddle +30%
    t._drain_events()
    k = {a["kind"]: a for a in t.alerts if a["symbol"] == "STK8"}
    check("OI wall shift (resistance 1350 -> 1400) after it holds", "OI_SHIFT" in k and "1,350 → 1,400" in k["OI_SHIFT"]["reason"])
    check("PCR shift alert", "PCR" in k and k["PCR"]["dir"] == "UP")
    check("ATM straddle expansion alert", "STRADDLE" in k and "+30%" in k["STRADDLE"]["reason"])
    st = t.sig["STK8"]
    st["str_pair"] = ("other-ce", "other-pe")              # the ATM strike moved since the baseline
    n_str = sum(1 for a in t.alerts if a["kind"] == "STRADDLE")
    t.det.cool = {}
    load(1400.0, 1250.0, 3, 90.0); t.stock_signals(now + 90); t._drain_events()
    check("straddle: a new ATM strike resets the baseline (no cross-strike '+%' alert)",
          sum(1 for a in t.alerts if a["kind"] == "STRADDLE") == n_str and st["str0"] == 90.0)
    uk = t.u.stocks["STK8"]["underlying_key"]
    o = T.session_open_ts(time.time())
    for i, px in enumerate([1300, 1305, 1296, 1302]):
        t.on_data(uk, {"ltp": px}, o + 60 + i * 120)                 # inside the 15-min opening range
    t.on_data(uk, {"ltp": 1310}, o + 20 * 60)
    t._drain_events()
    orb = [a for a in t.alerts if a["symbol"] == "STK8" and a["kind"] == "ORB"]
    check("opening-range breakout (stock)", orb and orb[0]["dir"] == "UP" and "1,305" in orb[0]["reason"])


def test_futures():
    t, p, n = make()
    t.rebalance()
    fm = {m["symbol"] + ("F" if m["front"] else "N"): k for k, m in t.fut_meta.items()}
    check("front + next month futures per stock", len(t.fut_meta) == 436 and "STK9F" in fm and "STK9N" in fm)
    uk = t.u.stocks["STK9"]["underlying_key"]
    now = time.time()
    t.on_data(uk, {"ltp": 1000.0}, now)
    t.on_data(fm["STK9N"], {"oi": 300000}, now)
    t.on_data(fm["STK9F"], {"ltp": 1005.0, "prev_close": 990.0, "oi": 1100000, "prev_oi": 1000000, "volume": 5000}, now)
    r = t.fut_row("STK9")
    check("futures row: basis, OI chg, long buildup, rollover",
          r["basis"] == 5.0 and r["basis_pct"] == 0.5 and r["oi_chg_pct"] == 10.0 and r["buildup"] == "LB"
          and r["rollover_pct"] == 21.4, str(r))
    t.on_data(uk, {"ltp": 1010.0}, now + 1)
    t.on_data(fm["STK9F"], {"ltp": 1004.0}, now + 2)           # futures now BELOW spot -> discount
    t._drain_events()
    k = {a["kind"]: a for a in t.alerts if a["symbol"] == "STK9"}
    check("FUT_BUILDUP alert with reason", "FUT_BUILDUP" in k and "LONG BUILDUP" in k["FUT_BUILDUP"]["reason"])
    check("BASIS flip alert (premium -> discount)", "BASIS" in k and "to discount" in k["BASIS"]["reason"])
    s9 = [x for x in t.summary() if x["symbol"] == "STK9"][0]
    check("summary carries futures basis / buildup / rollover", s9["fut_buildup"] == "LB" and s9["rollover_pct"] == 21.4)
    check("futures list endpoint data", any(x["symbol"] == "STK9" for x in t.futures()))
    t.on_data(uk, {"ltp": 1010.0, "prev_close": 1000.0}, now + 3)
    s9 = [x for x in t.summary() if x["symbol"] == "STK9"][0]
    check("stock day change % for the UP/DOWN filter", s9["chg_pct"] == 1.0 and s9["spot"] == 1010.0)


def test_analytics():
    t, p, n = make()
    t.rebalance()
    sym = "STK10"
    uk = t.u.stocks[sym]["underlying_key"]
    now = T.session_open_ts(time.time()) + 2 * 3600
    t.on_data(uk, {"ltp": 1300.0}, now)
    legs = {(m["strike"], m["opt"]): k for k, m in t.sel.items() if m["symbol"] == sym and m["front"]}
    for (K, o), k in legs.items():
        intrinsic = max(0, (1300 - K) if o == "CE" else (K - 1300))
        oi = 50000 if (o == "PE" and K == 1250) else 60000 if (o == "CE" and K == 1350) else 5000
        t.on_data(k, {"ltp": intrinsic + 18 * 2.718 ** (-abs(K - 1300) / 60), "oi": oi}, now)
    t.compute_greeks(now)
    t.analytics(now)
    a = t.anal[sym]
    check("max pain computed from live OI", a["max_pain"] is not None and 1250 <= a["max_pain"] <= 1350, str(a["max_pain"]))
    check("GEX (₹ cr per 1%) + IV skew + expected move from ATM straddle",
          a["gex_cr"] is not None and a["skew"] is not None and a["straddle"] and a["exp_hi"] > 1300 > a["exp_lo"],
          f"(gex {a['gex_cr']} skew {a['skew']} straddle {a['straddle']})")
    t.on_data(uk, {"ltp": a["exp_hi"] + 5}, now + 60)
    t.analytics(now + 60)
    t._drain_events()
    check("EXP_MOVE alert when spot breaks the implied range", any(x["kind"] == "EXP_MOVE" and x["symbol"] == sym for x in t.alerts))
    # IV rank against stored history
    class H:
        def iv_stats(self, s, cur=None):
            from trackers.history import History
            h = History.__new__(History)
            h.iv_hist = {s: [("2026-10-%02d" % i, 10.0 + i, None) for i in range(1, 21)]}
            return History.iv_stats(h, s, cur)
        def hist_of(self, *a):
            return None
    t.hist = H()
    t.hist.contract = lambda tok: None
    t.analytics(now + 90)
    check("IV rank / percentile vs history (rank clamped 0-100)", t.anal[sym]["iv_rank"] is not None and 0 <= t.anal[sym]["iv_rank"] <= 100
          and t.anal[sym]["iv_pctile"] is not None,
          f"(rank {t.anal[sym]['iv_rank']} pct {t.anal[sym]['iv_pctile']})")


def test_nse_extra_and_alerts():
    from trackers.nse_extra import NseExtra
    x = NseExtra(cache=tempfile.mkdtemp(), fetch=False)
    txt = ('"Participant wise Open Interest",,,,,,,,,,,,,,\nClient Type,a,b,c,d,e,f,g,h,i,j,k,l,m,n\n'
           "FII,1000,3000,10,5,1,1,1,1,1,1,1,1,2000,3000\nDII,500,100,10,5,1,1,1,1,1,1,1,1,600,200\n"
           "Pro,10,10,1,1,1,1,1,1,1,1,1,1,1,1\nClient,10,10,1,1,1,1,1,1,1,1,1,1,1,1\n")
    txt2 = txt.replace("FII,1000,3000", "FII,4000,2000")
    x.participants = [{"date": "2026-11-25", "rows": x.parse_participants(txt)},
                      {"date": "2026-11-26", "rows": x.parse_participants(txt2)}]
    v = x.participant_view()
    f = [r for r in v["rows"] if r["who"] == "FII"][0]
    check("participant OI: FII net index futures + change", f["fut_idx"] == 2000 and f["fut_idx_chg"] == 4000)
    x.delivery = {"STK11": [{"date": f"d{i}", "close": 100, "prev_close": 100, "qty": 1000, "deliv_qty": 300, "deliv_pct": 30}
                            for i in range(20)] + [{"date": "d20", "close": 104, "prev_close": 100, "qty": 2000,
                                                    "deliv_qty": 1300, "deliv_pct": 65}]}
    d = x.delivery_info("STK11")
    check("delivery %: vs 20-day average", d["deliv_pct"] == 65 and d["deliv_avg20"] == 30 and d["deliv_qty_x20"] == 4.33)
    x.deals = {"date": "26-Nov-2026", "bulk": [], "block": [{"kind": "BLOCK", "symbol": "STK12", "name": "S", "client": "BIG MF",
                                                             "side": "BUY", "qty": 100000, "price": 1300, "date": "26-Nov-2026"}]}
    x.sector = {"STK11": "Banks", "STK12": "IT"}
    t, p, n = make(extra=x)
    t.rebalance()
    _TG.clear()
    t.tg.path = os.path.join(TMP, "tg.json")
    json.dump({"bot_token": "T", "chat_id": "1"}, open(t.tg.path, "w"))
    t.extra_alerts()
    kinds = {(a["symbol"], a["kind"]) for a in t.alerts}
    check("DELIVERY accumulation + DEAL + FII alerts", {("STK11", "DELIVERY"), ("STK12", "DEAL"), ("MARKET", "FII")} <= kinds, str(kinds))
    fii = [a for a in t.alerts if a["kind"] == "FII"][0]
    check("FII flip detected in reason", "FLIPPED LONG" in fii["reason"])
    t.tg.flush_sync()
    check("Telegram push for selected kinds", any("DELIVERY" in m for m in _TG) and any("FII" in m for m in _TG), f"({len(_TG)} msgs)")
    s11 = [r for r in t.summary() if r["symbol"] == "STK11"][0]
    check("summary: sector + delivery", s11["sector"] == "Banks" and s11["deliv_pct"] == 65)
    sec = {o["sector"]: o for o in t.sectors()}
    check("sector heatmap rows", "Banks" in sec and "Other" in sec and sec["Banks"]["stocks"] == 1)


def test_export_api():
    from fastapi.testclient import TestClient
    import main
    c = TestClient(main.app)
    main.tracker.alerts.append({"id": 1, "symbol": "X", "kind": "PRICE", "dir": "UP", "time": "2026-11-27 10:00:00",
                                "ts": 1, "reason": "test ₹", "legs": [{"a": 1}], "news": []})
    r = c.get("/api/tracker/export?what=alerts&fmt=csv")
    check("CSV export (Excel-ready, UTF-8 BOM)", r.status_code == 200 and r.text.startswith("﻿") and "reason" in r.text)
    r = c.get("/api/tracker/export?what=alerts&fmt=xlsx")
    check("XLSX export", r.status_code == 200 and r.content[:2] == b"PK")
    check("bad export target rejected", c.get("/api/tracker/export?what=nope").status_code == 400)


def test_board_fast_topn():
    t, p, n = make(FakeProvider("dhan", 25000))
    t.rebalance()
    rnd = random.Random(3)
    now = time.time()
    keys = list(t.sel)[:3000]
    for i, k in enumerate(keys):
        t.on_data(k, {"ltp": 50.0, "prev_close": 50.0, "oi": 1000, "prev_oi": 1000, "volume": 100}, now)
        t.on_data(k, {"ltp": 50 * (1 + rnd.uniform(-0.3, 0.3)), "oi": int(1000 * rnd.uniform(0.5, 2)), "volume": 100 + i}, now + 30)
    full = sorted((t._row(k, t.sel[k]) for k in keys), key=lambda r: -abs(r["chg_win_pct"]))[:60]
    fast = t.board(None, 60, "move")
    check("top-N fast path == full sort (move)", [r["key"] for r in fast] == [r["key"] for r in full]
          or [abs(r["chg_win_pct"]) for r in fast] == [abs(r["chg_win_pct"]) for r in full])
    up = t.board(None, 60, "move", sign="UP")
    dn = t.board(None, 60, "oi", sign="DOWN")
    check("server-side UP / DOWN filter", up and all(r["chg_win_pct"] > 0 for r in up) and dn and all(r["oi_chg_pct"] < 0 for r in dn))
    t0 = time.perf_counter()
    for srt in ("move", "volume", "oi", "unusual", "iv"):
        t.board(None, 60, srt)
    check("5 top-strike views over 25,000 strikes < 0.5 s", time.perf_counter() - t0 < 0.5, f"({(time.perf_counter() - t0) * 1000:.0f} ms)")


def test_auto_never_dhan_from_env_only():
    """trkProvider=auto must NOT pick Dhan from DHAN_* env vars alone (live bot owns those + all 5 WS)."""
    old_env = {k: os.environ.get(k) for k in ("DHAN_CLIENT_ID", "DHAN_ACCESS_TOKEN")}
    old_path, old_prov = P.DHAN_CRED_PATH, SET["trkProvider"]
    try:
        os.environ["DHAN_CLIENT_ID"], os.environ["DHAN_ACCESS_TOKEN"] = "1100", "envtok"
        P.DHAN_CRED_PATH = os.path.join(TMP, "no_dhan.json")
        if os.path.exists(P.DHAN_CRED_PATH):
            os.remove(P.DHAN_CRED_PATH)

        def pick(mode, upstox=True):
            SET["trkProvider"] = mode
            d = P.DhanProvider()
            d.start_feed = lambda *a: None
            provs = {"dhan": d}
            if upstox:
                provs["upstox"] = FakeProvider("upstox")
            t = T.StockOptionsTracker(None, FakeNews(), detector=T.Detector(get=lambda k: SET[k]),
                                      providers=provs, history=False, context=False, extra=False)
            return t.choose_provider().name, d
        name, d = pick("auto")
        check("auto + DHAN env vars only (no dhan.json) -> upstox", name == "upstox" and d.available())
        check("explicit trkProvider=dhan still honours env vars", pick("dhan")[0] == "dhan")
        with open(P.DHAN_CRED_PATH, "w", encoding="utf-8") as f:
            json.dump({"client_id": "1100", "access_token": "filetok"}, f)
        # auto prefers a working Upstox (never compete with a Dhan bot for the account's quote budget);
        # with no Upstox, dhan.json lets auto use Dhan
        check("auto + dhan.json + working Upstox -> upstox", pick("auto")[0] == "upstox")
        check("auto + dhan.json, no Upstox -> dhan", pick("auto", upstox=False)[0] == "dhan")
        check("trkProvider=upstox wins over dhan.json", pick("upstox")[0] == "upstox")
    finally:
        os.remove(P.DHAN_CRED_PATH) if os.path.exists(P.DHAN_CRED_PATH) else None
        P.DHAN_CRED_PATH, SET["trkProvider"] = old_path, old_prov
        for k, v in old_env.items():
            os.environ.pop(k, None) if v is None else os.environ.__setitem__(k, v)


if __name__ == "__main__":
    for fn in [test_25000_allocation, test_recentre_and_new_strikes, test_detector, test_volume_burst,
               test_alerts_news_match, test_rest_merge_summary_ladder, test_vwap, test_dhan_packets,
               test_dhan_split, test_dhan_master_csv, test_dhan_websocket_roundtrip, test_dhan_rest, test_dhan_pro, test_oi_baseline, test_feeder, test_results, test_premarket, test_moveboard, test_archive, test_second_dhan_account, test_botfeed, test_bse_filings, test_alert_audit_fixes, test_news_relevance,
               test_history, test_history_in_tracker, test_trend, test_trend_saved_and_alerted,
               test_iv_greeks_and_spike, test_depth_and_context, test_stock_signals, test_futures, test_analytics, test_nse_extra_and_alerts, test_export_api, test_board_fast_topn, test_auto_never_dhan_from_env_only, test_speed]:
        print(fn.__name__)
        fn()
    print(f"\nALL {len(PASS)} CHECKS PASSED")
