"""Previous-day OI from the live feed itself, so "OI change" never mixes two sources.

Dhan REST quotes carry today's OI but no previous-day OI, so the tracker used NSE bhavcopy for the
baseline. The two sources can disagree on the same evening: on 2026-11-28 the Dhan quote for
HDFCBANK Dec futures said 246,262,250 while the 27-Nov bhavcopy said 235,474,200 (+4.6%). The next
morning every such contract would then show a fake OI build-up from the first tick.

This keeps, per instrument and per provider, the last OI the feed reported on each day:
    key -> [day, oi, final, prev_day, prev_oi]
`final` = the value was seen at/after the close (15:25 IST or later, or on a weekend), so a day the
tracker stopped at noon never becomes a baseline (the tracker then falls back to bhavcopy).
Saved to data/oi_base_<provider>.json, written atomically every few minutes by the tracker.
"""
import json
import os
import threading


class OiBaseline:
    def __init__(self, path):
        self.path = path
        self.rec = {}
        self._lock = threading.Lock()
        self.dirty = False
        self.load()

    def load(self):
        try:
            with open(self.path, encoding="utf-8") as f:
                d = json.load(f)
            self.rec = {k: list(v) for k, v in (d.get("keys") or {}).items() if isinstance(v, list) and len(v) == 5}
        except (OSError, ValueError):
            self.rec = {}

    def save(self):
        if not self.dirty:
            return False
        with self._lock:
            data = {"keys": {k: list(v) for k, v in self.rec.items()}}
            self.dirty = False
        os.makedirs(os.path.dirname(self.path) or ".", exist_ok=True)
        tmp = self.path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, separators=(",", ":"))
        os.replace(tmp, self.path)
        return True

    def record(self, key, oi, day, final):
        """Feed reported `oi` for `key` on `day` (YYYY-MM-DD); `final` = at/after the close."""
        if oi is None:
            return
        r = self.rec.get(key)
        if r is None:
            self.rec[key] = [day, oi, bool(final), None, None]
        elif r[0] == day:
            if r[1] == oi and (r[2] or not final):
                return
            r[1] = oi
            r[2] = r[2] or bool(final)
        elif r[0] < day:                 # new day: yesterday's closing value becomes the baseline
            # (a day that never reached the close gives no baseline: an older one would be stale)
            self.rec[key] = [day, oi, bool(final)] + ([r[0], r[1]] if r[2] else [None, None])
        else:
            return                       # clock went back: ignore
        self.dirty = True

    def prev(self, key, today):
        """The feed's closing OI from the last earlier day, or None."""
        r = self.rec.get(key)
        if not r:
            return None
        if r[0] < today:                 # nothing seen today yet: the last day counts only if it reached the close
            return r[1] if r[2] else None
        if r[3] is not None and r[3] < today:
            return r[4]
        return None

    def __len__(self):
        return len(self.rec)
