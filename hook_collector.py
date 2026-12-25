# -*- coding: utf-8 -*-
"""Cursor hook 收集器：由 Cursor 调起，从 stdin 读事件 JSON 写入 tracker.sqlite。
用法: python hook_collector.py <hook_event_name>
必须保持静默（不向 stdout 输出任何内容），任何异常都吞掉并记到 data/hook_errors.log。
"""
import os
import sys
import json
import traceback

BASE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BASE)


def _log_error(msg):
    try:
        os.makedirs(os.path.join(BASE, "data"), exist_ok=True)
        with open(os.path.join(BASE, "data", "hook_errors.log"), "a", encoding="utf-8") as f:
            f.write("[%s] %s\n" % (__import__("datetime").datetime.now().isoformat(timespec="seconds"), msg))
    except Exception:
        pass


def main():
    event = sys.argv[1] if len(sys.argv) > 1 else ""
    try:
        raw = sys.stdin.buffer.read()
        text = raw.decode("utf-8", "replace").lstrip("\ufeff").strip()
        payload = json.loads(text) if text else {}
        if not isinstance(payload, dict):
            payload = {}
    except Exception:
        payload = {}
    if not event:
        event = payload.get("hook_event_name") or payload.get("hookEventName") or "unknown"
    try:
        import tracker
        tracker.record_hook_event(event, payload)
    except Exception:
        _log_error("%s\n%s" % (event, traceback.format_exc()))


if __name__ == "__main__":
    main()
