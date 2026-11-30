"""Start the tracker server without a console window (for a Windows logon task).

Run with the venv's pythonw.exe. Does what TRACKER_START.bat does, minus the window:
  * paper mode only, DHAN_* env vars cleared; the provider stays as saved in Settings (never forced
    to a Dhan feed: the live bot shares the account's WebSocket and quote limits);
  * does nothing if something already listens on 127.0.0.1:8000;
  * output goes to data/tracker.log.
"""
import os
import runpy
import socket
import sys

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))     # antigravity-py


def port_busy(port=8000):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.settimeout(0.5)
        return s.connect_ex(("127.0.0.1", port)) == 0


def main():
    if port_busy():
        return 0
    os.chdir(BASE)
    sys.path.insert(0, BASE)
    os.makedirs(os.path.join(BASE, "data"), exist_ok=True)
    log = open(os.path.join(BASE, "data", "tracker.log"), "a", buffering=1, encoding="utf-8")
    sys.stdout = sys.stderr = log
    for k in ("DHAN_CLIENT_ID", "DHAN_ACCESS_TOKEN"):
        os.environ.pop(k, None)
    os.environ["TRADE_MODE"] = "paper"
    os.environ["PYTHONIOENCODING"] = "utf-8"
    import config
    # paper only. The provider is left as saved in Settings: Dhan's 1 call/s market-quote budget is
    # shared with the live bot on the same account (30-11: both got HTTP 429/805), so it must not be
    # forced on here.
    config.save_overrides({"TRADE_MODE": "paper"})
    runpy.run_path(os.path.join(BASE, "main.py"), run_name="__main__")
    return 0


if __name__ == "__main__":
    sys.exit(main())
