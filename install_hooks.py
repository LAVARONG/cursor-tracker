# -*- coding: utf-8 -*-
"""把 Tracker 采集脚本注册进 ~/.cursor/hooks.json（保留已有 hooks，幂等）。"""
import os
import sys
import json
import shutil
import datetime

BASE = os.path.dirname(os.path.abspath(__file__))
HOOKS_PATH = os.path.expanduser(os.environ.get("CURSOR_HOOKS_PATH") or "~/.cursor/hooks.json")
PY = sys.executable
SCRIPT = os.path.join(BASE, "hook_collector.py")
EVENTS = ["beforeSubmitPrompt", "afterAgentResponse", "stop"]


def cmd_for(ev):
    # 注意：可执行文件路径不能加外层双引号，否则 Cursor 会改走 PowerShell 7（pwsh.exe）导致失败；
    # 本路径无空格，直接裸写可执行文件，与现有 node 钩子同款写法。
    return '%s "%s" %s' % (os.path.normpath(PY), SCRIPT.replace("\\", "/"), ev)


def main():
    os.makedirs(os.path.dirname(HOOKS_PATH), exist_ok=True)
    if os.path.exists(HOOKS_PATH):
        with open(HOOKS_PATH, "r", encoding="utf-8-sig") as f:
            cfg = json.load(f)
        if not isinstance(cfg, dict):
            raise ValueError("hooks.json 顶层不是 JSON 对象，已中止修改")
        backup = HOOKS_PATH + ".bak-" + datetime.datetime.now().strftime("%Y%m%d%H%M%S%f")
        shutil.copyfile(HOOKS_PATH, backup)
        print("backup:", backup)
    else:
        cfg = {"version": 1, "hooks": {}}
    hooks = cfg.setdefault("hooks", {})
    for ev in EVENTS:
        arr = hooks.setdefault(ev, [])
        if not isinstance(arr, list):
            arr = []
            hooks[ev] = arr
        cmd = cmd_for(ev)
        arr[:] = [x for x in arr if not (isinstance(x, dict) and "hook_collector.py" in str(x.get("command", "")))]
        arr.append({"command": cmd, "timeout": 10})
    with open(HOOKS_PATH, "w", encoding="utf-8") as f:
        json.dump(cfg, f, ensure_ascii=False, indent=2)
    print("hooks.json updated:", HOOKS_PATH)
    print(json.dumps(cfg, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
