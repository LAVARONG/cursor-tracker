# -*- coding: utf-8 -*-
"""Cursor 用量/任务跟踪核心：SQLite 存储、hook 写入、会话库扫描、快照查询。"""
import os
import re
import json
import time
import struct
import sqlite3
import datetime

BASE = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE, "data")
DB_PATH = os.environ.get("CURSOR_TRACKER_DB") or os.path.join(DATA_DIR, "tracker.sqlite")
SESSIONS_DIR = os.path.expanduser(
    os.environ.get("CURSOR_TRACKER_SESSIONS_DIR") or "~/.grok/agent-host-daemon/sessions"
)

ACTIVE_WINDOW_MS = 30 * 60 * 1000   # 30 分钟无活动视为中断
IDLE_AFTER_MS = 90 * 1000           # 90 秒无新事件显示为“等待输出”
SCAN_VERSION = "3"                  # 会话内容解析结构版本，升级时触发近 30 天重扫重建

SYNTHETIC_USER_TAGS = (
    "<user_info>", "<system_reminder>", "<open_and_recently_viewed_files>",
    "<summary>", "<system_notification>",
)

SCHEMA = """
CREATE TABLE IF NOT EXISTS hook_events(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ts_ms INTEGER NOT NULL,
  hook TEXT NOT NULL,
  conversation_id TEXT,
  generation_id TEXT,
  model TEXT,
  model_id TEXT,
  payload TEXT
);
CREATE TABLE IF NOT EXISTS turns(
  generation_id TEXT PRIMARY KEY,
  conversation_id TEXT,
  prompt TEXT,
  requested_model TEXT,
  requested_model_id TEXT,
  started_ms INTEGER,
  ended_ms INTEGER,
  status TEXT DEFAULT 'running',
  loop_count INTEGER,
  model TEXT,
  input_tokens INTEGER DEFAULT 0,
  output_tokens INTEGER DEFAULT 0,
  cache_read_tokens INTEGER DEFAULT 0,
  cache_write_tokens INTEGER DEFAULT 0,
  reasoning_tokens INTEGER DEFAULT 0,
  estimated_cost_usd REAL,
  last_activity_ms INTEGER,
  workspace TEXT,
  models_json TEXT
);
CREATE TABLE IF NOT EXISTS calls(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  generation_id TEXT,
  conversation_id TEXT,
  ts_ms INTEGER,
  model TEXT,
  model_id TEXT,
  input_tokens INTEGER DEFAULT 0,
  output_tokens INTEGER DEFAULT 0,
  cache_read_tokens INTEGER DEFAULT 0,
  cache_write_tokens INTEGER DEFAULT 0,
  text TEXT
);
CREATE TABLE IF NOT EXISTS sessions(
  session_id TEXT PRIMARY KEY,
  title TEXT,
  created_ms INTEGER,
  updated_ms INTEGER,
  archived INTEGER DEFAULT 0,
  workspaces TEXT,
  models TEXT,
  user_msgs INTEGER DEFAULT 0,
  assistant_msgs INTEGER DEFAULT 0,
  last_rowid INTEGER DEFAULT 0,
  scanned_ms INTEGER,
  file_mtime_ms INTEGER DEFAULT 0,
  meta_mtime_ms INTEGER DEFAULT 0
);
CREATE TABLE IF NOT EXISTS session_msgs(
  session_id TEXT NOT NULL,
  blob_rowid INTEGER NOT NULL,
  kind TEXT NOT NULL,
  model TEXT,
  est INTEGER DEFAULT 0,
  is_uq INTEGER DEFAULT 0,
  PRIMARY KEY(session_id, blob_rowid)
);
CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT);
CREATE INDEX IF NOT EXISTS idx_calls_gen ON calls(generation_id);
CREATE INDEX IF NOT EXISTS idx_calls_ts ON calls(ts_ms);
CREATE INDEX IF NOT EXISTS idx_turns_conv ON turns(conversation_id);
CREATE INDEX IF NOT EXISTS idx_session_msgs_sid ON session_msgs(session_id, blob_rowid);
"""

_initialized = False


def now_ms():
    return int(time.time() * 1000)


def connect():
    global _initialized
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    con = sqlite3.connect(DB_PATH, timeout=20)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA busy_timeout=20000")
    if not _initialized:
        con.execute("PRAGMA journal_mode=WAL")
        con.executescript(SCHEMA)
        cols = {r[1] for r in con.execute("PRAGMA table_info(turns)")}
        for col, ddl in (("workspace", "TEXT"), ("models_json", "TEXT"), ("est_tokens", "INTEGER DEFAULT 0")):
            if col not in cols:
                try:
                    con.execute("ALTER TABLE turns ADD COLUMN %s %s" % (col, ddl))
                except Exception:
                    pass
        scols = {r[1] for r in con.execute("PRAGMA table_info(sessions)")}
        for col, ddl in (("file_mtime_ms", "INTEGER DEFAULT 0"), ("meta_mtime_ms", "INTEGER DEFAULT 0")):
            if col not in scols:
                try:
                    con.execute("ALTER TABLE sessions ADD COLUMN %s %s" % (col, ddl))
                except Exception:
                    pass
        con.commit()
        _initialized = True
    return con


def _s(v, limit=None):
    if v is None:
        return None
    if not isinstance(v, str):
        v = str(v)
    v = v.strip()
    if limit and len(v) > limit:
        v = v[:limit]
    return v or None


def _num(v):
    if v is None or v == "":
        return None
    try:
        return int(v)
    except Exception:
        try:
            return int(float(v))
        except Exception:
            return None


def _tokens(p):
    return {
        "input": _num(p.get("input_tokens")) or 0,
        "output": _num(p.get("output_tokens")) or 0,
        "cache_read": _num(p.get("cache_read_tokens")) or 0,
        "cache_write": _num(p.get("cache_write_tokens")) or 0,
        "reasoning": _num(p.get("reasoning_tokens")) or 0,
    }


def _cost_usd(p):
    for key in ("estimated_cost", "cost"):
        v = p.get(key)
        if isinstance(v, dict):
            for k in ("totalCents", "total_cents", "cents", "amountCents"):
                c = _num(v.get(k))
                if c is not None:
                    return c / 100.0
        c = _num(v)
        if c is not None and c > 0:
            return c / 100.0
    return None


# ---------------------------------------------------------------------------
# Hook ingestion (called from hook_collector.py in a short-lived process)
# ---------------------------------------------------------------------------
def _workspace_from_payload(p):
    wr = p.get("workspace_roots")
    if isinstance(wr, list) and wr:
        ws = _s(wr[0], 400)
        if ws:
            # "/d:/work/demo-project" -> "d:/work/demo-project"
            if len(ws) > 2 and ws[0] == "/" and ws[2] == ":":
                ws = ws[1:]
            return ws.replace("/", "\\") if len(ws) > 2 and ws[1] == ":" else ws
    return None


def record_hook_event(hook, p):
    if not isinstance(p, dict):
        p = {}
    ts = now_ms()
    conv = _s(p.get("conversation_id"))
    gen = _s(p.get("generation_id"))
    model = _s(p.get("model"))
    model_id = _s(p.get("model_id"))
    ws = _workspace_from_payload(p)
    raw = json.dumps(p, ensure_ascii=False)[:200000]

    con = connect()
    try:
        con.execute(
            "INSERT INTO hook_events(ts_ms,hook,conversation_id,generation_id,model,model_id,payload) VALUES(?,?,?,?,?,?,?)",
            (ts, hook, conv, gen, model, model_id, raw),
        )
        if hook == "beforeSubmitPrompt":
            _on_before_submit(con, ts, p, conv, gen, model, model_id, ws)
        elif hook == "afterAgentResponse":
            _on_after_agent_response(con, ts, p, conv, gen, model, model_id, ws)
        elif hook == "stop":
            _on_stop(con, ts, p, conv, gen, model, model_id, ws)
        con.commit()
    finally:
        con.close()


def _on_before_submit(con, ts, p, conv, gen, model, model_id, ws=None):
    prompt = _s(p.get("prompt"), 6000)
    if not gen:
        gen = "%s@%d" % (conv or "unknown", ts)
    if conv:
        # 同一会话内发起了新一轮，上一轮不可能仍在“进行中”（防止 stop 漏报导致一直等待输出）
        con.execute(
            """UPDATE turns SET status='aborted', ended_ms=?
               WHERE conversation_id=? AND status='running' AND COALESCE(started_ms,0) <= ?""",
            (ts, conv, ts),
        )
    con.execute(
        """INSERT INTO turns(generation_id, conversation_id, prompt, requested_model, requested_model_id,
                             started_ms, status, last_activity_ms, workspace)
           VALUES(?,?,?,?,?,?,'running',?,?)
           ON CONFLICT(generation_id) DO UPDATE SET
             conversation_id = COALESCE(excluded.conversation_id, turns.conversation_id),
             prompt = COALESCE(excluded.prompt, turns.prompt),
             requested_model = COALESCE(excluded.requested_model, turns.requested_model),
             requested_model_id = COALESCE(excluded.requested_model_id, turns.requested_model_id),
             started_ms = COALESCE(turns.started_ms, excluded.started_ms),
             workspace = COALESCE(excluded.workspace, turns.workspace),
             status = CASE WHEN turns.status IN ('completed','aborted') AND COALESCE(turns.ended_ms,0) >= excluded.started_ms
                           THEN turns.status ELSE 'running' END,
             ended_ms = CASE WHEN turns.status IN ('completed','aborted') AND COALESCE(turns.ended_ms,0) >= excluded.started_ms
                             THEN turns.ended_ms ELSE NULL END,
             last_activity_ms = MAX(COALESCE(turns.last_activity_ms, 0), excluded.last_activity_ms)""",
        (gen, conv, prompt, model, model_id, ts, ts, ws),
    )


def _latest_turn_for_conv(con, conv):
    if not conv:
        return None
    row = con.execute(
        "SELECT generation_id FROM turns WHERE conversation_id=? ORDER BY COALESCE(last_activity_ms, started_ms) DESC LIMIT 1",
        (conv,),
    ).fetchone()
    return row["generation_id"] if row else None


def _ensure_turn(con, ts, conv, gen, model, model_id):
    if not gen:
        gen = _latest_turn_for_conv(con, conv) or "%s@%d" % (conv or "unknown", ts)
    row = con.execute("SELECT generation_id FROM turns WHERE generation_id=?", (gen,)).fetchone()
    if not row:
        con.execute(
            "INSERT INTO turns(generation_id, conversation_id, started_ms, status, last_activity_ms) VALUES(?,?,?,?,?)",
            (gen, conv, ts, "running", ts),
        )
    return gen


def _actual_model(model, model_id):
    actual = model_id or model
    if actual and actual.strip().lower() in ("default", "auto"):
        return None
    return actual


def _on_after_agent_response(con, ts, p, conv, gen, model, model_id, ws=None):
    gen = _ensure_turn(con, ts, conv, gen, model, model_id)
    t = _tokens(p)
    text = _s(p.get("text"), 2000) or ""
    actual = _actual_model(model, model_id)
    call_model = actual
    if not call_model:
        # hook 对 Auto 只回报 default，沿用本轮已从会话库解析出的实际模型
        r = con.execute("SELECT model FROM turns WHERE generation_id=?", (gen,)).fetchone()
        if r and r["model"] and r["model"].lower() not in ("default", "auto"):
            call_model = r["model"]
    con.execute(
        """INSERT INTO calls(generation_id, conversation_id, ts_ms, model, model_id,
                             input_tokens, output_tokens, cache_read_tokens, cache_write_tokens, text)
           VALUES(?,?,?,?,?,?,?,?,?,?)""",
        (gen, conv, ts, call_model, model_id, t["input"], t["output"], t["cache_read"], t["cache_write"], text),
    )
    con.execute(
        """UPDATE turns SET
             model = COALESCE(?, model),
             conversation_id = COALESCE(conversation_id, ?),
             workspace = COALESCE(?, workspace),
             last_activity_ms = MAX(COALESCE(last_activity_ms, 0), ?)
           WHERE generation_id = ?""",
        (actual, conv, ws, ts, gen),
    )


def _on_stop(con, ts, p, conv, gen, model, model_id, ws=None):
    gen = _ensure_turn(con, ts, conv, gen, model, model_id)
    t = _tokens(p)
    status = _s(p.get("status"), 60) or "stopped"
    status_l = status.lower()
    if status_l in ("completed", "complete", "success", "succeeded", "done", "ok"):
        status = "completed"
    loop_count = _num(p.get("loop_count"))
    provided = any(_num(p.get(k)) is not None for k in ("input_tokens", "output_tokens", "cache_read_tokens", "cache_write_tokens"))
    actual = _actual_model(model, model_id)
    if ws:
        con.execute("UPDATE turns SET workspace=COALESCE(workspace, ?) WHERE generation_id=?", (ws, gen))
    if provided:
        con.execute(
            """UPDATE turns SET status=?, ended_ms=?, loop_count=COALESCE(?, loop_count),
                   model=COALESCE(?, model),
                   input_tokens=?, output_tokens=?, cache_read_tokens=?, cache_write_tokens=?,
                   reasoning_tokens=COALESCE(?, reasoning_tokens),
                   estimated_cost_usd=COALESCE(?, estimated_cost_usd),
                   last_activity_ms=MAX(COALESCE(last_activity_ms,0), ?)
               WHERE generation_id=?""",
            (status, ts, loop_count, actual, t["input"], t["output"], t["cache_read"], t["cache_write"],
             _num(p.get("reasoning_tokens")) or 0, _cost_usd(p), ts, gen),
        )
    else:
        con.execute(
            """UPDATE turns SET status=?, ended_ms=?, loop_count=COALESCE(?, loop_count),
                   model=COALESCE(?, model),
                   last_activity_ms=MAX(COALESCE(last_activity_ms,0), ?)
               WHERE generation_id=?""",
            (status, ts, loop_count, actual, ts, gen),
        )
    # 如果 stop 没带 token 明细，用本轮各次模型调用之和补齐
    row = con.execute(
        "SELECT input_tokens,output_tokens,cache_read_tokens,cache_write_tokens FROM turns WHERE generation_id=?",
        (gen,),
    ).fetchone()
    stored = sum(row[i] or 0 for i in ("input_tokens", "output_tokens", "cache_read_tokens", "cache_write_tokens"))
    if stored == 0:
        s = con.execute(
            """SELECT COALESCE(SUM(input_tokens),0) i, COALESCE(SUM(output_tokens),0) o,
                      COALESCE(SUM(cache_read_tokens),0) cr, COALESCE(SUM(cache_write_tokens),0) cw
               FROM calls WHERE generation_id=?""",
            (gen,),
        ).fetchone()
        if (s["i"] or 0) + (s["o"] or 0) + (s["cr"] or 0) + (s["cw"] or 0) > 0:
            con.execute(
                """UPDATE turns SET input_tokens=?, output_tokens=?, cache_read_tokens=?, cache_write_tokens=?
                   WHERE generation_id=?""",
                (s["i"], s["o"], s["cr"], s["cw"], gen),
            )


# ---------------------------------------------------------------------------
# Local session DB scan (structured turn list + standalone JSON messages)
# ---------------------------------------------------------------------------
# 背景：cursorDiskKV 中 agentKv:blob: 既有纯 JSON 消息，也有 protobuf 包装（内嵌重复 JSON 文本）。
# 旧实现用正则扫原始字节，会把 protobuf 内嵌副本、<user_info>/<system_reminder> 等合成 user 消息重复计数。
# 现在：
#   - 消息只统计可 json.loads 的独立 {"role":...} 消息（按 SQL 前缀过滤，避免搬运大段工具输出）；
#   - 真实用户消息以 <user_query> 为准（无 <user_query> 的老格式会话回退到非合成 user 消息）；
#   - 每轮边界、精确结束时间与完成状态来自 agentHost:turns:* / root.lastTurn 指向的 turn 记录，
#     每轮模型来自该轮 prompt 节点 rowid 区间内的 assistant JSON 消息（content 块上的 modelName）。
MSG_SQL_FILTER = (
    "(substr(CAST(value AS TEXT),1,14)='{\"role\":\"user\"' "
    "OR substr(CAST(value AS TEXT),1,19)='{\"role\":\"assistant\"')"
)


def _read_varint(buf, pos):
    shift = 0
    res = 0
    while pos < len(buf):
        b = buf[pos]
        pos += 1
        res |= (b & 0x7F) << shift
        if not (b & 0x80):
            return res, pos
        shift += 7
        if shift > 70:
            break
    raise ValueError("varint overflow")


def _pb_fields(buf):
    out = []
    p = 0
    n = len(buf)
    try:
        while p < n:
            tag, p = _read_varint(buf, p)
            fn, wt = tag >> 3, tag & 7
            if fn == 0 or fn > 1000000:
                return None
            if wt == 0:
                v, p = _read_varint(buf, p)
            elif wt == 2:
                ln, p = _read_varint(buf, p)
                if ln < 0 or p + ln > n:
                    return None
                v = buf[p:p + ln]
                p += ln
            elif wt == 5:
                if p + 4 > n:
                    return None
                v = buf[p:p + 4]
                p += 4
            elif wt == 1:
                if p + 8 > n:
                    return None
                v = buf[p:p + 8]
                p += 8
            else:
                return None
            out.append((fn, wt, v))
    except Exception:
        return None
    return out


def _content_text(c):
    if isinstance(c, str):
        return c
    if isinstance(c, list):
        return "\n".join(b.get("text", "") for b in c if isinstance(b, dict) and isinstance(b.get("text"), str))
    return ""


def _is_real_user_prompt(text):
    if not text or not text.strip():
        return False
    if "<user_query>" in text:
        return True
    return not any(tag in text for tag in SYNTHETIC_USER_TAGS)


def _msg_model(j):
    po = j.get("providerOptions")
    m = None
    if isinstance(po, dict) and isinstance(po.get("cursor"), dict):
        m = po["cursor"].get("modelName")
    if not m and isinstance(j.get("content"), list):
        for blk in j["content"]:
            if isinstance(blk, dict) and isinstance(blk.get("providerOptions"), dict):
                cur = blk["providerOptions"].get("cursor")
                if isinstance(cur, dict) and cur.get("modelName"):
                    m = cur["modelName"]
                    break
    if m and str(m).strip().lower() in ("default", "auto"):
        return None
    return m


def _msg_est_tokens(j):
    """根据本轮已生成内容（正文/思考/工具入参）估算输出侧 Token，校准系数约 2.0x/0.68x。"""
    texts = []
    c = j.get("content")
    if isinstance(c, str):
        texts.append(c)
    elif isinstance(c, list):
        for blk in c:
            if not isinstance(blk, dict):
                continue
            bt = blk.get("type")
            if bt in ("text", "reasoning"):
                texts.append(blk.get("text") or "")
            elif bt == "tool-call":
                try:
                    texts.append(json.dumps(blk.get("args") if blk.get("args") is not None else (blk.get("input") or {}), ensure_ascii=False))
                except Exception:
                    pass
    s = "".join(texts)
    cjk = 0
    other = 0
    for ch in s:
        o = ord(ch)
        if o >= 0x2E80:
            cjk += 1
        elif not ch.isspace():
            other += 1
    return int(cjk * 2.0 + other * 0.68)


def _safe_mtime_ms(path):
    try:
        return int(os.path.getmtime(path) * 1000)
    except Exception:
        return 0


def updated_fallback(prev, file_mod, now):
    return prev.get("updated_ms") or file_mod or now


def sync_sessions(scan_days=7, scan_all=False, progress=None):
    """扫描 ~/.grok/agent-host-daemon/sessions：
    meta.json 元数据全量增量更新；会话消息按 rowid 增量入库 session_msgs；
    再从当前 turn 记录重算线性轮次状态/模型并校准 turns 表。"""
    con = connect()
    now = now_ms()
    scanned = 0
    try:
        ver_row = con.execute("SELECT value FROM meta WHERE key='scan_version'").fetchone()
        version_changed = (not ver_row) or ver_row["value"] != SCAN_VERSION
        if version_changed:
            con.execute("UPDATE sessions SET last_rowid=0")
            con.execute("DELETE FROM session_msgs")
            con.commit()

        known = {
            r["session_id"]: dict(r)
            for r in con.execute("SELECT session_id,last_rowid,scanned_ms,file_mtime_ms,meta_mtime_ms,updated_ms FROM sessions")
        }
        if not os.path.isdir(SESSIONS_DIR):
            return 0

        for entry in os.scandir(SESSIONS_DIR):
            if not entry.is_dir():
                continue
            sid = entry.name
            d = entry.path
            meta_path = os.path.join(d, "meta.json")
            if not os.path.isfile(meta_path):
                continue
            sqlite_path = os.path.join(d, "session.sqlite")
            if not os.path.isfile(sqlite_path):
                continue
            prev = known.get(sid) or {}
            meta_mtime = _safe_mtime_ms(meta_path)
            file_mod = max(_safe_mtime_ms(sqlite_path), _safe_mtime_ms(sqlite_path + "-wal"))

            s_id = sid
            meta = None
            if meta_mtime > (prev.get("meta_mtime_ms") or 0) or not prev:
                try:
                    with open(meta_path, "r", encoding="utf-8") as f:
                        meta = json.load(f)
                except Exception:
                    meta = None
                if isinstance(meta, dict):
                    s_id = meta.get("sessionId") or sid
                    title = _s(meta.get("title"), 300)
                    created = _num(meta.get("createdAtMs"))
                    updated = _num(meta.get("updatedAtMs"))
                    archived = 1 if meta.get("isArchived") else 0
                    workspaces = meta.get("workspacePaths") if isinstance(meta.get("workspacePaths"), list) else []
                    con.execute(
                        """INSERT INTO sessions(session_id,title,created_ms,updated_ms,archived,workspaces,meta_mtime_ms)
                           VALUES(?,?,?,?,?,?,?)
                           ON CONFLICT(session_id) DO UPDATE SET
                             title=excluded.title, created_ms=COALESCE(excluded.created_ms, sessions.created_ms),
                             updated_ms=COALESCE(excluded.updated_ms, sessions.updated_ms),
                             archived=excluded.archived, workspaces=excluded.workspaces,
                             meta_mtime_ms=excluded.meta_mtime_ms""",
                        (s_id, title or "(未命名)", created, updated, archived, json.dumps(workspaces, ensure_ascii=False), meta_mtime),
                    )
                    con.commit()

            has_running = con.execute(
                "SELECT 1 FROM turns WHERE conversation_id=? AND status='running' LIMIT 1", (s_id,)
            ).fetchone() is not None
            prev_rowid = (prev.get("last_rowid") or 0) if not version_changed else 0
            prev_fmod = prev.get("file_mtime_ms") or 0

            # 文件无变化且无进行中任务：跳过内容扫描
            if prev_rowid > 0 and prev_fmod >= file_mod and not has_running and not version_changed:
                continue

            # 未重读 meta.json 时沿用数据库里的 updated_ms 判断活跃天数（session.sqlite 的 mtime 可能是迁移时间）
            meta_upd = meta.get("updatedAtMs") if isinstance(meta, dict) else prev.get("updated_ms")
            age_ref = meta_upd or updated_fallback(prev, file_mod, now)
            age_days = (now - age_ref) / 86400000.0
            window = max(scan_days or 7, 30) if version_changed else scan_days
            eligible = scan_all or window is None or age_days <= window or has_running
            if not eligible:
                # 老会话元数据已入库；未做过内容扫描时不伪造 scanned_ms
                continue

            last_rowid = 0 if version_changed else prev_rowid
            info = _scan_one_session(con, s_id, sqlite_path, last_rowid, file_mod)
            if info is None:
                con.rollback()
                continue
            con.execute(
                """UPDATE sessions SET models=?, user_msgs=?, assistant_msgs=?,
                     last_rowid=?, scanned_ms=?, file_mtime_ms=?, meta_mtime_ms=? WHERE session_id=?""",
                (
                    json.dumps(info["models"], ensure_ascii=False), info["user_msgs"], info["assistant_msgs"],
                    info["last_rowid"], now_ms(), file_mod, meta_mtime, s_id,
                ),
            )
            _reconcile_session_turns(con, s_id, info["turns"], info["live_ms"], now_ms())
            con.commit()
            if info["changed"]:
                scanned += 1
            if progress:
                progress(s_id, info["msg_delta"])

        con.execute("INSERT INTO meta(key,value) VALUES('last_sync_ms',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (str(now_ms()),))
        if version_changed:
            con.execute("INSERT INTO meta(key,value) VALUES('scan_version',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (SCAN_VERSION,))
        con.commit()
    finally:
        con.close()
    # 为超出本次扫描窗口的未解析旧轮次做会话级模型兜底回填
    backfill_turn_models()
    return scanned


def _scan_one_session(con, s_id, sqlite_path, last_rowid, file_mod):
    try:
        src = sqlite3.connect("file:%s?mode=ro" % sqlite_path.replace("\\", "/"), uri=True, timeout=10)
    except Exception:
        return None
    msg_delta = 0
    try:
        max_row = src.execute("SELECT MAX(rowid) m FROM cursorDiskKV").fetchone()[0] or 0
        if max_row < last_rowid:
            last_rowid = 0
        if last_rowid == 0:
            con.execute("DELETE FROM session_msgs WHERE session_id=?", (s_id,))

        # 1) 增量读取新的纯 JSON user/assistant 消息进本地缓存表
        q = (
            "SELECT rowid, value FROM cursorDiskKV WHERE key LIKE 'agentKv:blob:%' AND rowid > ? "
            "AND " + MSG_SQL_FILTER + " ORDER BY rowid"
        )
        batch = []
        cur = src.execute(q, (last_rowid,))
        while True:
            chunk = cur.fetchmany(500)
            if not chunk:
                break
            for rid, val in chunk:
                if not val:
                    continue
                try:
                    j = json.loads(bytes(val).decode("utf-8"))
                except Exception:
                    continue
                if not isinstance(j, dict):
                    continue
                role = j.get("role")
                if role == "user":
                    txt = _content_text(j.get("content"))
                    if not _is_real_user_prompt(txt):
                        continue
                    is_uq = 1 if "<user_query>" in txt else 0
                    batch.append((s_id, rid, "user", None, 0, is_uq))
                    msg_delta += 1
                elif role == "assistant":
                    batch.append((s_id, rid, "asst", _msg_model(j), _msg_est_tokens(j), 0))
                    msg_delta += 1
            if batch:
                con.executemany("INSERT OR REPLACE INTO session_msgs VALUES(?,?,?,?,?,?)", batch)
                batch = []

        # 2) 读取当前 turn 记录（已提交的 turns 列表 + 最新 lastTurn）
        turn_hashes = []
        seen_th = set()
        for k, v in src.execute("SELECT key, value FROM cursorDiskKV WHERE key LIKE 'agentHost:turns:%' ORDER BY key"):
            if v:
                b = bytes(v)
                if len(b) == 32 and b not in seen_th:
                    seen_th.add(b)
                    turn_hashes.append(b)
        root_hex = None
        mrow = src.execute("SELECT value FROM ItemTable WHERE key='agentHost:sessionManifest'").fetchone()
        if mrow and mrow[0]:
            try:
                manifest = json.loads(mrow[0].decode("utf-8") if isinstance(mrow[0], bytes) else mrow[0])
                root_hex = manifest.get("latestRootBlobIdHex")
            except Exception:
                pass
        if not root_hex:
            try:
                mp = os.path.join(os.path.dirname(sqlite_path), "meta.json")
                with open(mp, encoding="utf-8") as f:
                    root_hex = json.load(f).get("latestRootBlobIdHex")
            except Exception:
                pass
        if root_hex:
            rr = src.execute("SELECT value FROM cursorDiskKV WHERE key=?", ("agentKv:blob:" + root_hex,)).fetchone()
            if rr and rr[0]:
                rb = bytes(rr[0])
                try:
                    ln = struct.unpack("<I", rb[:4])[0]
                    rhdr = json.loads(rb[4:4 + ln].decode("utf-8"))
                    lt = rhdr.get("lastTurn")
                    if lt:
                        ltb = bytes.fromhex(lt)
                        if ltb not in seen_th:
                            seen_th.add(ltb)
                            turn_hashes.append(ltb)
                except Exception:
                    pass

        # 分批按主键取 turn blob 与 prompt 元数据 blob（避免全表扫描）
        raw_turns = []
        for i in range(0, len(turn_hashes), 300):
            chunk = turn_hashes[i:i + 300]
            phs = ["agentKv:blob:" + h.hex() for h in chunk]
            placeholders = ",".join("?" * len(phs))
            for (val,) in src.execute("SELECT value FROM cursorDiskKV WHERE key IN (%s)" % placeholders, phs):
                pf = _pb_fields(bytes(val)) if val else None
                if not pf:
                    continue
                inners = [v for fn, wt, v in pf if fn == 1 and wt == 2]
                if not inners:
                    continue
                f_in = _pb_fields(inners[0]) or []
                gen = next((v.decode("utf-8") for fn, wt, v in f_in if fn == 3 and wt == 2 and len(v) == 36), None)
                ph = next((v for fn, wt, v in f_in if fn == 1 and wt == 2 and len(v) == 32), None)
                f17 = next((_pb_fields(v) for fn, wt, v in f_in if fn == 17 and wt == 2), None)
                st_code = next((v for fn, wt, v in f17 if fn == 2 and wt == 0), None) if f17 else None
                t0 = next((v for fn, wt, v in f17 if fn == 3 and wt == 0), None) if f17 else None
                t1 = next((v for fn, wt, v in f17 if fn == 4 and wt == 0), None) if f17 else None
                if ph:
                    raw_turns.append({"gen": gen, "ph": ph, "t0": t0, "t1": t1, "st": st_code})

        prompt_keys = list({t["ph"]: True for t in raw_turns}.keys())
        prow = {}
        for i in range(0, len(prompt_keys), 300):
            chunk = prompt_keys[i:i + 300]
            ks = ["agentKv:blob:" + h.hex() for h in chunk]
            placeholders = ",".join("?" * len(ks))
            for rid, key, val in src.execute("SELECT rowid, key, value FROM cursorDiskKV WHERE key IN (%s)" % placeholders, ks):
                h = bytes.fromhex(key.split(":")[-1])
                f25 = [v for fn, wt, v in (_pb_fields(bytes(val)) or []) if fn == 25 and wt == 0]
                prow[h] = (rid, f25[0] if f25 else None)

        by_prid = {}
        for t in raw_turns:
            pr = prow.get(t["ph"])
            if not pr:
                continue
            prid, pts = pr
            t["prid"] = prid
            if t["t0"] is None:
                t["t0"] = pts
            # 同一 prompt 的多个快照保留带结束时间/状态信息最新的那条
            old = by_prid.get(prid)
            if old is None or (t["t1"] is not None and old.get("t1") is None):
                by_prid[prid] = t
        st_turns = sorted(by_prid.values(), key=lambda t: t["prid"])

        # 3) 从本地 session_msgs 聚合会话总统计与每轮模型/估算 token（指针扫描，O(N)）
        msgs = con.execute(
            "SELECT blob_rowid r, kind k, model m, est e, is_uq u FROM session_msgs WHERE session_id=? ORDER BY blob_rowid",
            (s_id,),
        ).fetchall()
        sess_models = {}
        user_msgs = 0
        asst_msgs = 0
        uq_total = 0
        non_uq_users = 0
        for m in msgs:
            if m["k"] == "asst":
                asst_msgs += 1
                if m["m"]:
                    sess_models[m["m"]] = sess_models.get(m["m"], 0) + 1
            else:
                non_uq_users += 1
                uq_total += m["u"] or 0
        # 有 <user_query> 时严格按 <user_query> 计数；老格式全都没有时按非合成 user 计数
        user_msgs = uq_total if uq_total > 0 else non_uq_users

        turn_model_usage = {}
        idx = 0
        nmsg = len(msgs)
        for i, st in enumerate(st_turns):
            lo = st["prid"]
            hi = st_turns[i + 1]["prid"] if i + 1 < len(st_turns) else None
            mc = {}
            est = 0
            uq = 0
            anum = 0
            while idx < nmsg and msgs[idx]["r"] < lo:
                idx += 1
            j = idx
            while j < nmsg and (hi is None or msgs[j]["r"] < hi):
                row = msgs[j]
                if row["k"] == "asst":
                    anum += 1
                    est += row["e"] or 0
                    if row["m"]:
                        mc[row["m"]] = mc.get(row["m"], 0) + 1
                else:
                    uq += row["u"] or 0
                j += 1
            st["models"] = mc
            st["est"] = est
            st["asst_n"] = anum
            st["uq"] = uq
            st.pop("ph", None)
            for mname in mc.keys():
                turn_model_usage[mname] = turn_model_usage.get(mname, 0) + 1

        # 会话“消息数”按聊天口径：用户提问数 / 助手回复轮次数；模型分布按使用轮次数统计
        if st_turns:
            out_assistant_msgs = len(st_turns)
            out_models = turn_model_usage
        else:
            out_assistant_msgs = asst_msgs
            out_models = sess_models

        return {
            "changed": msg_delta > 0,
            "msg_delta": msg_delta,
            "last_rowid": max_row,
            "models": out_models,
            "user_msgs": user_msgs,
            "assistant_msgs": out_assistant_msgs,
            "turns": st_turns,
            "live_ms": file_mod or now_ms(),
        }
    except Exception:
        return None
    finally:
        try:
            src.close()
        except Exception:
            pass


def _status_from_code(code):
    if code == 2:
        return "completed"
    if code == 4:
        return "aborted"
    return "stopped"


def _reconcile_session_turns(con, s_id, st_turns, live_ms, now):
    """用会话库的真实轮次记录校准 hook turns：
    - 补全漏掉 stop hook 的轮次结束时间与完成/中止状态；
    - 回填每轮实际模型（Auto 模式 hook 只给 default）和进行中估算 token；
    - 用会话文件最近活动时间刷新进行中轮次的 last_activity_ms；
    - 关闭已被后续轮次取代却仍挂 running 的孤儿轮次。"""
    db_turns = con.execute(
        """SELECT generation_id, status, started_ms, ended_ms, last_activity_ms, model,
                  input_tokens, output_tokens, cache_read_tokens, cache_write_tokens
           FROM turns WHERE conversation_id=? ORDER BY COALESCE(started_ms,0)""",
        (s_id,),
    ).fetchall()
    if not db_turns and not st_turns:
        return

    by_gen = {}
    for st in st_turns:
        g = st.get("gen")
        if g and (g not in by_gen or (st.get("t1") is not None and by_gen[g].get("t1") is None)):
            by_gen[g] = st

    matched_st = set()
    for t in db_turns:
        st = None
        cand = by_gen.get(t["generation_id"])
        if cand is not None and id(cand) not in matched_st:
            st = cand
        elif (t["status"] or "running") == "running":
            best_d = 20001
            for s in st_turns:
                if id(s) in matched_st or not s.get("t0"):
                    continue
                d = abs((t["started_ms"] or 0) - s["t0"])
                if d < best_d:
                    best_d = d
                    st = s
        if st is not None:
            matched_st.add(id(st))

        mcount = (st.get("models") or {}) if st else {}
        top = max(mcount, key=lambda k: mcount[k]) if mcount else None
        if top is None and t["model"] and t["model"].lower() not in ("default", "auto"):
            top = t["model"]

        if st is not None:
            est = st.get("est") or 0
            new_status = t["status"]
            new_ended = t["ended_ms"]
            new_act = t["last_activity_ms"] or t["started_ms"] or 0
            if st.get("t1"):
                if ((t["status"] or "running") == "running" or not new_ended
                        or ((t["status"] == "aborted") and st.get("st") == 2)):
                    new_status = _status_from_code(st.get("st"))
                    new_ended = st["t1"]
                if new_status != "running":
                    new_act = max(new_act, st["t1"])
            else:
                if (t["status"] or "running") == "running":
                    new_act = max(new_act, live_ms or 0)
            con.execute(
                """UPDATE turns SET status=?, ended_ms=?, last_activity_ms=?,
                     model=COALESCE(?, model), models_json=COALESCE(?, models_json),
                     est_tokens=? WHERE generation_id=?""",
                (
                    new_status, new_ended, new_act, top,
                    json.dumps(mcount, ensure_ascii=False) if mcount else None,
                    est, t["generation_id"],
                ),
            )
        elif (t["status"] or "running") == "running":
            # 未被 turn 记录覆盖（可能刚提交还没写入会话库）
            pass

    # 孤儿 running 轮次清理：同一会话已有更晚的轮次开始，或长时间未在活动记录里出现
    running_now = con.execute(
        """SELECT generation_id, started_ms, last_activity_ms, input_tokens, output_tokens,
                  cache_read_tokens, cache_write_tokens
           FROM turns WHERE conversation_id=? AND status='running'""",
        (s_id,),
    ).fetchall()
    all_starts = sorted([x for x in [t["started_ms"] for t in db_turns] + [s.get("t0") for s in st_turns] if x])
    for t in running_now:
        st0 = t["started_ms"] or 0
        later = [x for x in all_starts if x > st0 + 1000]
        idle_ms = now - (t["last_activity_ms"] or st0 or now)
        if later or idle_ms > 15 * 60 * 1000:
            end_ts = min(later) if later else (t["last_activity_ms"] or now)
            if end_ts < st0:
                end_ts = st0
            has_tok = sum(t[k] or 0 for k in ("input_tokens", "output_tokens", "cache_read_tokens", "cache_write_tokens")) > 0
            con.execute(
                "UPDATE turns SET status=?, ended_ms=? WHERE generation_id=? AND status='running'",
                ("completed" if has_tok else "aborted", end_ts, t["generation_id"]),
            )

    # 已解析轮次的 model 回填到对应 calls 明细
    resolved = con.execute(
        "SELECT generation_id, model FROM turns WHERE conversation_id=? AND model IS NOT NULL AND model<>'' AND lower(model) NOT IN ('default','auto')",
        (s_id,),
    ).fetchall()
    for r in resolved:
        con.execute(
            "UPDATE calls SET model=? WHERE generation_id=? AND (model IS NULL OR model='' OR lower(model) IN ('default','auto'))",
            (r["model"], r["generation_id"]),
        )


def backfill_turn_models():
    """回填仍未解析模型的轮次：优先用本轮 models_json，再回退到会话主模型，并同步 calls 明细。"""
    con = connect()
    n = 0
    try:
        rows = con.execute(
            "SELECT generation_id, conversation_id, models_json FROM turns WHERE model IS NULL OR model='' OR lower(model) IN ('default','auto')"
        ).fetchall()
        for r in rows:
            top = None
            mj = {}
            if r["models_json"]:
                try:
                    mj = json.loads(r["models_json"]) or {}
                    if mj:
                        top = max(mj, key=lambda k: mj[k])
                except Exception:
                    mj = {}
            if not top:
                srow = con.execute("SELECT models FROM sessions WHERE session_id=?", (r["conversation_id"],)).fetchone()
                if srow and srow["models"]:
                    try:
                        sm = json.loads(srow["models"]) or {}
                        if sm:
                            top = max(sm, key=lambda k: sm[k])
                    except Exception:
                        pass
            if not top:
                continue
            con.execute(
                "UPDATE turns SET model=?, models_json=COALESCE(models_json, ?) WHERE generation_id=?",
                (top, json.dumps(mj or {top: 1}, ensure_ascii=False), r["generation_id"]),
            )
            con.execute(
                "UPDATE calls SET model=? WHERE generation_id=? AND (model IS NULL OR model='' OR lower(model) IN ('default','auto'))",
                (top, r["generation_id"]),
            )
            n += 1
        con.commit()
    finally:
        con.close()
    return n


# ---------------------------------------------------------------------------
# Snapshot for dashboard
# ---------------------------------------------------------------------------
def _fmt_local_date(ms):
    return datetime.datetime.fromtimestamp(ms / 1000.0).strftime("%Y-%m-%d")


def get_snapshot(days=14):
    con = connect()
    try:
        now = now_ms()
        conv_ids = set()
        sess_rows = con.execute("SELECT * FROM sessions ORDER BY updated_ms DESC").fetchall()
        sess_map = {}
        for r in sess_rows:
            try:
                ws = json.loads(r["workspaces"]) if r["workspaces"] else []
            except Exception:
                ws = []
            try:
                models = json.loads(r["models"]) if r["models"] else {}
            except Exception:
                models = {}
            sess_map[r["session_id"]] = {
                "id": r["session_id"],
                "title": r["title"] or "(未命名)",
                "workspaces": ws,
                "workspace": (ws[0] if ws else ""),
                "created_ms": r["created_ms"],
                "updated_ms": r["updated_ms"],
                "archived": bool(r["archived"]),
                "models": models,
                "user_msgs": r["user_msgs"] or 0,
                "assistant_msgs": r["assistant_msgs"] or 0,
                "scanned_ms": r["scanned_ms"],
            }
        turn_rows = con.execute("SELECT * FROM turns").fetchall()
        call_rows = con.execute("SELECT * FROM calls ORDER BY ts_ms ASC").fetchall()

        calls_by_gen = {}
        for c in call_rows:
            calls_by_gen.setdefault(c["generation_id"], []).append(c)

        turns = []
        model_agg = {}
        for t in turn_rows:
            gen = t["generation_id"]
            cl = calls_by_gen.get(gen, [])
            csum = {
                "input": sum(c["input_tokens"] or 0 for c in cl),
                "output": sum(c["output_tokens"] or 0 for c in cl),
                "cache_read": sum(c["cache_read_tokens"] or 0 for c in cl),
                "cache_write": sum(c["cache_write_tokens"] or 0 for c in cl),
            }
            stored = {
                "input": t["input_tokens"] or 0,
                "output": t["output_tokens"] or 0,
                "cache_read": t["cache_read_tokens"] or 0,
                "cache_write": t["cache_write_tokens"] or 0,
            }
            tok = stored if sum(stored.values()) > 0 else csum
            tok = dict(tok)
            tok["total"] = sum(tok.values())
            tok["reasoning"] = t["reasoning_tokens"] or 0
            s = sess_map.get(t["conversation_id"]) if t["conversation_id"] else None
            # 每轮用到的模型：结合 turn 模型、每轮模型分布(models_json) 与 calls，过滤 Auto/default
            def _real_m(m):
                return bool(m) and str(m).strip().lower() not in ("default", "auto")

            mj = {}
            if t["models_json"]:
                try:
                    raw_mj = json.loads(t["models_json"])
                    if isinstance(raw_mj, dict):
                        mj = {k: v for k, v in raw_mj.items() if _real_m(k) and (v or 0) > 0}
                except Exception:
                    mj = {}
            mset = []
            t_model = t["model"] if _real_m(t["model"]) else None
            if t_model:
                mset.append(t_model)
            for k in mj.keys():
                if k not in mset:
                    mset.append(k)
            for c in cl:
                if _real_m(c["model"]) and c["model"] not in mset:
                    mset.append(c["model"])
            # 最后回退到会话主模型，避免已扫描会话仍显示“待解析”
            sess_top = None
            if s and s["models"]:
                sm = {k: v for k, v in s["models"].items() if _real_m(k) and (v or 0) > 0}
                if sm:
                    sess_top = max(sm, key=lambda k: sm[k])
            model_val = t_model or (mset[0] if mset else None) or sess_top or ""
            if model_val and model_val not in mset:
                mset.insert(0, model_val)
            call_models = [c["model"] if _real_m(c["model"]) else (model_val or "") for c in cl]
            item = {
                "generation_id": gen,
                "conversation_id": t["conversation_id"],
                "title": (s["title"] if s else "") or "",
                "workspace": (t["workspace"] or ((s["workspace"] if s else "") or "")) or "",
                "prompt": (t["prompt"] or ""),
                "requested_model": t["requested_model_id"] or t["requested_model"] or "",
                "model": model_val,
                "models": mset,
                "models_detail": mj,
                "started_ms": t["started_ms"] or t["last_activity_ms"] or now,
                "ended_ms": t["ended_ms"],
                "last_activity_ms": t["last_activity_ms"] or t["started_ms"] or now,
                "status": t["status"] or "running",
                "loop_count": t["loop_count"],
                "tokens": tok,
                "est_tokens": t["est_tokens"] or 0,
                "calls_count": len(cl),
                "cost_usd": t["estimated_cost_usd"],
                "calls": [
                    {
                        "ts_ms": c["ts_ms"],
                        "model": cm,
                        "input": c["input_tokens"] or 0,
                        "output": c["output_tokens"] or 0,
                        "cache_read": c["cache_read_tokens"] or 0,
                        "cache_write": c["cache_write_tokens"] or 0,
                        "text": (c["text"] or "")[:240],
                    }
                    for c, cm in zip(cl, call_models)
                ],
            }
            turns.append(item)

            # 模型分布：按每轮实际模型归属 Token（多模型轮次按各模型消息数占比分摊），不重复累加 calls
            if tok["total"] > 0:
                weights = mj if mj else ({model_val: 1} if model_val else {})
                wsum = sum(weights.values()) or 1
                total_tok = tok["total"]
                if weights:
                    # 先向下取整，再把舍入余数分给权重最大的模型，保证模型 Token 之和 == 总 Token
                    parts = []
                    alloc_sum = 0
                    for k, w in sorted(weights.items(), key=lambda kv: kv[1], reverse=True):
                        share = total_tok * w // wsum
                        parts.append([k, share, w])
                        alloc_sum += share
                    parts[0][1] += (total_tok - alloc_sum)
                    for k, share, _w in parts:
                        a = model_agg.setdefault(k, {"model": k, "calls": 0, "turns": 0, "tokens": 0})
                        a["tokens"] += share
                        a["turns"] += 1
                        a["calls"] += 1
                else:
                    a = model_agg.setdefault("待解析", {"model": "待解析", "calls": 0, "turns": 0, "tokens": 0})
                    a["tokens"] += total_tok
                    a["turns"] += 1
                    a["calls"] += 1

        # 按最近活动倒序
        turns.sort(key=lambda x: x["last_activity_ms"] or 0, reverse=True)

        today = _fmt_local_date(now)
        today_start = int(datetime.datetime.now().replace(hour=0, minute=0, second=0, microsecond=0).timestamp() * 1000)

        def bucket_of(t):
            return {"tokens": t["tokens"]["total"], "calls": t["calls_count"], "turns": 1,
                    "input": t["tokens"]["input"], "output": t["tokens"]["output"],
                    "cache_read": t["tokens"]["cache_read"], "cache_write": t["tokens"]["cache_write"]}

        total_b = {"tokens": 0, "calls": 0, "turns": 0, "input": 0, "output": 0, "cache_read": 0, "cache_write": 0}
        today_b = dict(total_b)
        for t in turns:
            tk = bucket_of(t)
            for k in total_b:
                total_b[k] += tk[k]
                if (t["last_activity_ms"] or 0) >= today_start:
                    today_b[k] += tk[k]

        # 趋势（近 N 天，含 token 全 0 的日子）
        day_keys = []
        base = datetime.date.today()
        for i in range(days - 1, -1, -1):
            day_keys.append((base - datetime.timedelta(days=i)).strftime("%Y-%m-%d"))
        trend_map = {d: {"date": d, "tokens": 0, "input": 0, "output": 0, "cache_read": 0, "cache_write": 0, "calls": 0, "turns": 0} for d in day_keys}
        for t in turns:
            d = _fmt_local_date(t["last_activity_ms"] or now)
            if d in trend_map:
                tr = trend_map[d]
                tr["tokens"] += t["tokens"]["total"]
                tr["input"] += t["tokens"]["input"]
                tr["output"] += t["tokens"]["output"]
                tr["cache_read"] += t["tokens"]["cache_read"]
                tr["cache_write"] += t["tokens"]["cache_write"]
                tr["calls"] += t["calls_count"]
                tr["turns"] += 1
        trend = [trend_map[d] for d in day_keys]

        model_list = sorted(model_agg.values(), key=lambda x: x["tokens"], reverse=True)
        total_model_tokens = sum(m["tokens"] for m in model_list) or 1
        for m in model_list:
            m["share"] = round(m["tokens"] * 100.0 / total_model_tokens, 1)

        # 活跃任务
        active = []
        for t in turns:
            if t["status"] == "running" and t["ended_ms"] is None and (now - (t["last_activity_ms"] or 0)) <= ACTIVE_WINDOW_MS:
                a = dict(t)
                a["elapsed_ms"] = now - (t["started_ms"] or now)
                a["idle_ms"] = now - (t["last_activity_ms"] or now)
                a["waiting"] = a["idle_ms"] > IDLE_AFTER_MS
                active.append(a)
        active.sort(key=lambda x: x["started_ms"] or 0, reverse=True)

        # 会话历史列表：附加该会话的 hook token 汇总
        conv_tokens = {}
        for t in turns:
            cid = t["conversation_id"]
            if not cid:
                continue
            c = conv_tokens.setdefault(cid, {"tokens": 0, "turns": 0})
            c["tokens"] += t["tokens"]["total"]
            c["turns"] += 1
        sessions = []
        for s in sorted(sess_map.values(), key=lambda x: x["updated_ms"] or 0, reverse=True):
            item = dict(s)
            item["hook_tokens"] = (conv_tokens.get(s["id"]) or {}).get("tokens", 0)
            item["hook_turns"] = (conv_tokens.get(s["id"]) or {}).get("turns", 0)
            sessions.append(item)

        # 最近调用（用于“实时流水”）
        model_by_gen = {t["generation_id"]: t["model"] for t in turns if t["model"]}
        recent_calls = []
        for c in call_rows[-80:][::-1]:
            s = sess_map.get(c["conversation_id"]) if c["conversation_id"] else None
            cm = c["model"] if (c["model"] and c["model"].lower() not in ("default", "auto")) else model_by_gen.get(c["generation_id"], "")
            recent_calls.append({
                "ts_ms": c["ts_ms"],
                "model": cm or "待解析",
                "conversation_id": c["conversation_id"],
                "generation_id": c["generation_id"],
                "title": (s["title"] if s else "") or "",
                "input": c["input_tokens"] or 0,
                "output": c["output_tokens"] or 0,
                "cache_read": c["cache_read_tokens"] or 0,
                "cache_write": c["cache_write_tokens"] or 0,
                "total": (c["input_tokens"] or 0) + (c["output_tokens"] or 0) + (c["cache_read_tokens"] or 0) + (c["cache_write_tokens"] or 0),
            })

        first_hook = con.execute("SELECT MIN(ts_ms) m FROM hook_events").fetchone()["m"]
        last_sync = con.execute("SELECT value FROM meta WHERE key='last_sync_ms'").fetchone()
        return {
            "generated_at": now,
            "today": today,
            "kpis": {"today": today_b, "total": total_b, "active": len(active)},
            "active": active,
            "trend": trend,
            "models": model_list,
            "turns": turns[:400],
            "turns_total": len(turns),
            "sessions": sessions[:200],
            "sessions_total": len(sessions),
            "recent_calls": recent_calls,
            "first_hook_ms": first_hook,
            "last_sync_ms": int(last_sync["value"]) if last_sync else None,
        }
    finally:
        con.close()
