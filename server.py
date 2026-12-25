# -*- coding: utf-8 -*-
"""本地仪表盘服务： http://127.0.0.1:8765/
- GET /                 仪表盘页面
- GET /api/snapshot     全量快照 JSON
- POST /api/sync        触发一次会话库增量同步
后台线程每 5 秒把最近会话库的新增内容同步进 tracker.sqlite。
"""
import os
import sys
import json
import time
import threading
import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

BASE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BASE)
import tracker  # noqa: E402

WEB_DIR = os.path.join(BASE, "web")
_sync_lock = threading.Lock()


def _sync_loop(stop_evt):
    first = True
    while not stop_evt.is_set():
        try:
            with _sync_lock:
                # 首次扫最近 30 天（含解析结构升级重建）；之后只扫最近 2 天及活跃会话，增量很快
                tracker.sync_sessions(scan_days=30 if first else 2)
            first = False
        except Exception as e:
            sys.stderr.write("sync error: %s\n" % e)
        stop_evt.wait(5)


class _Server(ThreadingHTTPServer):
    # Windows 下 SO_REUSEADDR=1 会允许两个实例同时监听同一端口，导致请求随机打到旧进程
    allow_reuse_address = False
    daemon_threads = True


class Handler(BaseHTTPRequestHandler):
    server_version = "CursorTracker/1.0"

    def log_message(self, fmt, *args):
        pass

    def _send(self, code, body, ctype="application/json; charset=utf-8"):
        if isinstance(body, str):
            body = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = urlparse(self.path).path
        if path in ("/", "/index.html"):
            try:
                with open(os.path.join(WEB_DIR, "index.html"), "rb") as f:
                    self._send(200, f.read(), "text/html; charset=utf-8")
            except Exception as e:
                self._send(500, "missing web/index.html: %s" % e, "text/plain; charset=utf-8")
            return
        if path == "/api/snapshot":
            try:
                days = 14
                if "days=" in self.path:
                    try:
                        days = max(1, min(60, int(self.path.split("days=")[1].split("&")[0])))
                    except Exception:
                        pass
                snap = tracker.get_snapshot(days=days)
                self._send(200, json.dumps(snap, ensure_ascii=False, default=str))
            except Exception as e:
                import traceback
                self._send(500, json.dumps({"error": str(e), "trace": traceback.format_exc()}, ensure_ascii=False))
            return
        if path == "/favicon.ico":
            self._send(204, b"", "image/x-icon")
            return
        self._send(404, json.dumps({"error": "not found"}))

    def do_POST(self):
        path = urlparse(self.path).path
        if path == "/api/sync":
            def run():
                try:
                    with _sync_lock:
                        tracker.sync_sessions(scan_days=30)
                except Exception as e:
                    sys.stderr.write("manual sync error: %s\n" % e)
            threading.Thread(target=run, daemon=True).start()
            self._send(200, json.dumps({"ok": True}))
            return
        self._send(404, json.dumps({"error": "not found"}))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8765)
    ap.add_argument("--no-sync", action="store_true")
    args = ap.parse_args()

    tracker.connect().close()
    try:
        n = tracker.backfill_turn_models()
        if n:
            print("backfilled %d unresolved turn model(s)" % n, flush=True)
    except Exception as e:
        sys.stderr.write("backfill error: %s\n" % e)
    stop_evt = threading.Event()
    if not args.no_sync:
        threading.Thread(target=_sync_loop, args=(stop_evt,), daemon=True).start()
    httpd = _Server((args.host, args.port), Handler)
    print("Cursor tracker dashboard: http://%s:%d/" % (args.host, args.port), flush=True)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        stop_evt.set()


if __name__ == "__main__":
    main()
