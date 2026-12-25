# -*- coding: utf-8 -*-
"""命令行同步：扫描本地 Cursor 会话库进 tracker.sqlite。
用法:
  python sync_history.py            # 只扫最近 7 天更新的会话（增量）
  python sync_history.py --days 30
  python sync_history.py --all      # 全量扫描（老会话很多，首次会慢）
"""
import sys
import time
import tracker


def main():
    scan_all = "--all" in sys.argv
    days = 7
    if "--days" in sys.argv:
        try:
            days = int(sys.argv[sys.argv.index("--days") + 1])
        except Exception:
            pass
    tracker.connect().close()
    t0 = time.time()
    n = tracker.sync_sessions(scan_days=None if scan_all else days, scan_all=scan_all,
                              progress=lambda sid, k: print("  scanned", sid[:8], k))
    nb = tracker.backfill_turn_models()
    print("done: sessions scanned=%d, turns backfilled=%d in %.1fs" % (n, nb, time.time() - t0))


if __name__ == "__main__":
    main()
