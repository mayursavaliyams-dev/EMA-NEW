"""Long-term archive of everything the tracker sees (news, alerts, morning reports, NSE bhavcopy).

Kept as plain daily files, never deleted, so 5 expiries / 1 year / 10 years is only a question of disk
space (the root can be an external drive: setting trkArchiveDir):
    <root>/news/<YYYY>/<YYYY-MM-DD>.jsonl        one F&O headline per line (Feeder, Dhan, NSE, results)
    <root>/alerts/<YYYY>/<YYYY-MM-DD>.jsonl      every alert as it was raised
    <root>/premarket/<YYYY>/<YYYY-MM-DD>.json    the morning findings
    <root>/bhavcopy/<YYYY>/<YYYYMMDD>.csv.gz     NSE F&O bhavcopy (slim), copied once a day
Lines are de-duplicated per day by id. Reading back is by time window, so a restart forgets nothing.
"""
import json
import os
import shutil
import threading
from datetime import datetime, timedelta, timezone

IST = timezone(timedelta(hours=5, minutes=30))


class Archive:
    def __init__(self, root):
        self.root = root
        self._lock = threading.Lock()
        self._ids = {}                      # (kind, day) -> ids already written
        self.error = None
        self.written = 0

    def _path(self, kind, day, ext=".jsonl"):
        return os.path.join(self.root, kind, day[:4], day + ext)

    def _known(self, kind, day):
        k = (kind, day)
        if k not in self._ids:
            ids = set()
            try:
                with open(self._path(kind, day), encoding="utf-8") as f:
                    for line in f:
                        try:
                            ids.add(json.loads(line).get("id"))
                        except ValueError:
                            pass
            except OSError:
                pass
            self._ids[k] = ids
            if len(self._ids) > 60:                      # keep only recent days in memory
                for old in sorted(self._ids)[:-30]:
                    self._ids.pop(old, None)
        return self._ids[k]

    def append(self, kind, items):
        """Write items ({id, ts, ...}) to their day's file; returns how many were new."""
        n = 0
        try:
            with self._lock:
                by_day = {}
                for it in items or []:
                    ts = it.get("ts") or datetime.now(IST).timestamp()
                    day = datetime.fromtimestamp(ts, IST).strftime("%Y-%m-%d")
                    iid = it.get("id") or f"{kind}:{ts}:{str(it.get('title') or it.get('reason') or '')[:60]}"
                    known = self._known(kind, day)
                    if iid in known:
                        continue
                    known.add(iid)
                    by_day.setdefault(day, []).append(dict(it, id=iid))
                for day, rows in by_day.items():
                    p = self._path(kind, day)
                    os.makedirs(os.path.dirname(p), exist_ok=True)
                    with open(p, "a", encoding="utf-8") as f:
                        for r in rows:
                            f.write(json.dumps(r, ensure_ascii=False, default=str) + "\n")
                    n += len(rows)
            self.written += n
            self.error = None
        except Exception as e:
            self.error = f"{type(e).__name__}: {e}"[:200]
        return n

    def read(self, kind, since_ts, until_ts=None):
        """Items of `kind` with since_ts <= ts < until_ts (oldest first)."""
        until_ts = until_ts or datetime.now(IST).timestamp() + 1
        out = []
        d = datetime.fromtimestamp(since_ts, IST).date()
        end = datetime.fromtimestamp(until_ts, IST).date()
        while d <= end:
            day = d.strftime("%Y-%m-%d")
            try:
                with open(self._path(kind, day), encoding="utf-8") as f:
                    for line in f:
                        try:
                            r = json.loads(line)
                        except ValueError:
                            continue
                        if since_ts <= (r.get("ts") or 0) < until_ts:
                            out.append(r)
            except OSError:
                pass
            d += timedelta(days=1)
        out.sort(key=lambda r: r.get("ts") or 0)
        return out

    def save_json(self, kind, day, obj):
        p = self._path(kind, day, ".json")
        os.makedirs(os.path.dirname(p), exist_ok=True)
        tmp = p + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(obj, f, ensure_ascii=False, default=str)
        os.replace(tmp, p)
        return p

    def copy_files(self, kind, src_dir, suffix=".csv.gz"):
        """Copy new files (e.g. daily bhavcopy) into <root>/<kind>/<YYYY>/; never overwrites or deletes."""
        n = 0
        try:
            for fn in sorted(os.listdir(src_dir)):
                if not fn.endswith(suffix) or not fn[:4].isdigit():
                    continue
                dst = os.path.join(self.root, kind, fn[:4], fn)
                if os.path.exists(dst):
                    continue
                os.makedirs(os.path.dirname(dst), exist_ok=True)
                shutil.copy2(os.path.join(src_dir, fn), dst)
                n += 1
        except OSError as e:
            self.error = f"{type(e).__name__}: {e}"[:200]
        return n

    def status(self):
        size, files, first = 0, 0, None
        try:
            for dp, _, fns in os.walk(self.root):
                for fn in fns:
                    files += 1
                    size += os.path.getsize(os.path.join(dp, fn))
                    if fn[:4].isdigit():
                        first = min(first or fn[:10], fn[:10])
        except OSError:
            pass
        return {"root": self.root, "files": files, "mb": round(size / 1e6, 1), "first": first,
                "written": self.written, "error": self.error}
