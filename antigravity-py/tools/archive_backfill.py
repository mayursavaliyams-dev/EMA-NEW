"""Fill the archive with what already exists: past alerts (tracker_alerts.json) and the last N days of
Feeder posts run through the tracker's F&O news filter (Feeder keeps the user's full history).

    python tools/archive_backfill.py [days=5]
Read-only on Feeder (get_posts). Prints counts only.
"""
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import config                                                     # noqa: E402
from trackers.archive import Archive                              # noqa: E402
from trackers.feeder_news import FeederClient, NewsFilter         # noqa: E402
from trackers.providers import DhanRestProvider                   # noqa: E402

IST = timezone(timedelta(hours=5, minutes=30))


def main(days=5):
    root = config.cfg("trkArchiveDir") or os.path.join(config.DATA, "archive")
    a = Archive(root)
    try:
        with open(os.path.join(config.DATA, "tracker_alerts.json"), encoding="utf-8") as f:
            al = json.load(f)
        n = a.append("alerts", [dict(x, id=f"alert:{x['id']}:{x['ts']:.0f}", legs=x.get("legs", [])[:5]) for x in al])
        print("alerts archived:", n, "of", len(al))
    except (OSError, ValueError) as e:
        print("alerts: none", type(e).__name__)
    names = {}
    for r in DhanRestProvider().load_rows():
        names.setdefault(r["symbol"], r.get("name") or r["symbol"])
    flt = NewsFilter(names)
    cl = FeederClient(os.path.join(config.BASE, "feeder.json"))
    since = datetime.now(IST) - timedelta(days=days)
    iso = since.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    fetched = kept = 0
    t0 = time.time()
    for i in range(3000):
        d = cl.call("get_posts", {"from_timestamp": iso, "limit": 100, "offset": i * 100}) or {}
        posts = d.get("posts") or []
        fetched += len(posts)
        items = [it for it in (flt.accept(p) for p in posts) if it]
        kept += a.append("news", items)
        if len(posts) < 100:
            break
        if i % 50 == 49:
            print(f"  ... {fetched} posts read, {kept} F&O news kept ({time.time() - t0:.0f}s)")
    print(f"feeder: {fetched} posts since {since:%d-%m %H:%M}, {kept} F&O news archived; filter {dict(flt.stats)}")
    print("archive:", json.dumps(a.status()))


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 5)
