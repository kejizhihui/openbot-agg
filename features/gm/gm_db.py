# openbot\features\gm\gm_db.py
"""
【群管理插件数据层】独立模块（download/group_manage.db）

职责：
  1. gm_groups  : 已配置管理的群（每群一套独立规则：发言权限/关键词/防刷屏/群设置）
  2. gm_logs    : 自动管理日志（删除/禁言/封禁/警告记录）

设计：
  - 独立库、独立表，与 gfiles（look.db / promote.db / media_cache.db）完全分开
  - web 进程（7777）与 bot 主进程都读写本库 → WAL + busy_timeout，避免 locked
  - 重置数据时删 download/ 目录即可全清（与项目约定一致）
"""
import os
import sqlite3
from core.database import _now

BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from core.database import DATA_DIR
DB_PATH = os.path.join(DATA_DIR, "group_manage.db")


def _conn():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    c = sqlite3.connect(DB_PATH, timeout=30)
    c.row_factory = sqlite3.Row
    try:
        c.execute("PRAGMA journal_mode=WAL")
        c.execute("PRAGMA busy_timeout=8000")
        c.execute("PRAGMA synchronous=NORMAL")
    except Exception:
        pass
    return c


def init_db():
    """建表（幂等）"""
    conn = _conn()
    try:
        # 群配置主表：每群一行
        conn.execute("""CREATE TABLE IF NOT EXISTS gm_groups (
            chat_id INTEGER PRIMARY KEY,
            name TEXT DEFAULT '',
            enabled INTEGER DEFAULT 0,
            mode TEXT DEFAULT 'all',              -- all=全员可发言 / wl=白名单可发言 / admin=仅管理员可发言
            whitelist TEXT DEFAULT '[]',          -- JSON 数组 [user_id, ...]
            kw_enabled INTEGER DEFAULT 0,
            kw TEXT DEFAULT '[]',                 -- JSON 数组 [关键词, ...]
            kw_action TEXT DEFAULT 'del',         -- del=仅删除 / warn=删除+警告 / mute=删除+禁言 / ban=删除+封禁
            flood_enabled INTEGER DEFAULT 0,
            flood_n INTEGER DEFAULT 5,            -- N 秒内
            flood_m INTEGER DEFAULT 10,           -- 发 M 条
            flood_t INTEGER DEFAULT 30,           -- 禁言 T 分钟
            cmds TEXT DEFAULT '[]',               -- 群命令白名单（JSON 数组，不带斜杠；空=群里命令全不响应）
            no_forwards INTEGER DEFAULT 0,        -- 群设置：禁止转发
            slow_enabled INTEGER DEFAULT 0,       -- 群设置：慢速模式
            slow_sec INTEGER DEFAULT 10,          -- 慢速 N 秒/条
            perms TEXT DEFAULT '',                -- 群设置：媒体权限 JSON {photo,video,sticker,link,poll,other}
            set_title TEXT DEFAULT '',            -- 群设置：群名（空=不修改）
            set_desc TEXT DEFAULT '',             -- 群设置：群描述（空=不修改）
            executor TEXT DEFAULT 'user',         -- 治理动作执行者：user=用户账号 / bot=机器人
            reply_by TEXT DEFAULT 'bot',          -- 警告/提示消息发送者：bot=机器人 / user=用户账号
            unbanned_ids TEXT DEFAULT '[]',       -- 当前被单独放行的成员（发言模式群权限同步用，JSON 数组）
            join_request INTEGER DEFAULT 0,          -- 入群审批（别人通过链接加入需管理员批准，仅超级群）
            updated_at TEXT
        )""")
        # 自动管理日志
        conn.execute("""CREATE TABLE IF NOT EXISTS gm_logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            chat_id INTEGER,
            chat_name TEXT DEFAULT '',
            user_id INTEGER,
            user_name TEXT DEFAULT '',
            content TEXT DEFAULT '',
            rule TEXT DEFAULT '',
            action TEXT DEFAULT '',
            result TEXT DEFAULT '',
            created_at TEXT,
            times INTEGER DEFAULT 1
        )""")
        conn.commit()
        # 兼容旧库：补充新增列（已存在则忽略）
        for col, ddl in (("executor", "TEXT DEFAULT 'user'"), ("reply_by", "TEXT DEFAULT 'bot'"), ("unbanned_ids", "TEXT DEFAULT '[]'"), ("join_request", "INTEGER DEFAULT 0"), ("cmds", "TEXT DEFAULT '[]'")):
            try:
                conn.execute(f"ALTER TABLE gm_groups ADD COLUMN {col} {ddl}")
            except Exception:
                pass
        try:
            conn.execute("ALTER TABLE gm_logs ADD COLUMN times INTEGER DEFAULT 1")
        except Exception:
            pass
        conn.commit()
    finally:
        conn.close()


# ===================== 群配置 =====================
def _row_to_dict(row):
    import json
    if not row:
        return None
    d = dict(row)
    for k in ("whitelist", "kw", "cmds"):
        try:
            d[k] = json.loads(d.get(k) or "[]")
        except Exception:
            d[k] = []
    try:
        d["perms"] = json.loads(d.get("perms") or "{}")
    except Exception:
        d["perms"] = {}
    try:
        d["unbanned_ids"] = json.loads(d.get("unbanned_ids") or "[]")
    except Exception:
        d["unbanned_ids"] = []
    return d


def get_all_groups():
    """全部已配置群（字典列表）"""
    conn = _conn()
    try:
        rows = conn.execute("SELECT * FROM gm_groups ORDER BY name").fetchall()
        return [_row_to_dict(r) for r in rows]
    finally:
        conn.close()


def get_group(chat_id):
    conn = _conn()
    try:
        row = conn.execute("SELECT * FROM gm_groups WHERE chat_id=?", (chat_id,)).fetchone()
        return _row_to_dict(row)
    finally:
        conn.close()


def save_group(cfg: dict) -> int:
    """新增或更新群配置（whitelist/kw/perms 自动 JSON 序列化）。返回 chat_id。"""
    import json
    chat_id = int(cfg.get("chat_id") or 0)
    if not chat_id:
        return 0
    conn = _conn()
    try:
        old = conn.execute("SELECT chat_id FROM gm_groups WHERE chat_id=?", (chat_id,)).fetchone()
        now = _now()
        if old:
            conn.execute(
                """UPDATE gm_groups SET name=?, enabled=?, mode=?, whitelist=?, kw_enabled=?, kw=?,
                   kw_action=?, flood_enabled=?, flood_n=?, flood_m=?, flood_t=?, cmds=?, no_forwards=?,
                   slow_enabled=?, slow_sec=?, perms=?, set_title=?, set_desc=?, executor=?, reply_by=?, unbanned_ids=?, join_request=?, updated_at=?
                   WHERE chat_id=?""",
                (cfg.get("name") or "", 1 if cfg.get("enabled") else 0,
                 cfg.get("mode") or "all",
                 json.dumps(cfg.get("whitelist") or [], ensure_ascii=False),
                 1 if cfg.get("kw_enabled") else 0,
                 json.dumps(cfg.get("kw") or [], ensure_ascii=False),
                 cfg.get("kw_action") or "del",
                 1 if cfg.get("flood_enabled") else 0,
                 int(cfg.get("flood_n") or 5), int(cfg.get("flood_m") or 10), int(cfg.get("flood_t") or 30),
                 json.dumps(cfg.get("cmds") or [], ensure_ascii=False),
                 1 if cfg.get("no_forwards") else 0,
                 1 if cfg.get("slow_enabled") else 0, int(cfg.get("slow_sec") or 10),
                 json.dumps(cfg.get("perms") or {}, ensure_ascii=False),
                 cfg.get("set_title") or "", cfg.get("set_desc") or "",
                 cfg.get("executor") or "user", cfg.get("reply_by") or "bot",
                 json.dumps(cfg.get("unbanned_ids") or [], ensure_ascii=False),
                 1 if cfg.get("join_request") else 0,
                 now, chat_id),
            )
        else:
            conn.execute(
                """INSERT INTO gm_groups (chat_id, name, enabled, mode, whitelist, kw_enabled, kw,
                   kw_action, flood_enabled, flood_n, flood_m, flood_t, cmds, no_forwards, slow_enabled,
                   slow_sec, perms, set_title, set_desc, executor, reply_by, unbanned_ids, join_request, updated_at)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (chat_id, cfg.get("name") or "", 1 if cfg.get("enabled") else 0,
                 cfg.get("mode") or "all",
                 json.dumps(cfg.get("whitelist") or [], ensure_ascii=False),
                 1 if cfg.get("kw_enabled") else 0,
                 json.dumps(cfg.get("kw") or [], ensure_ascii=False),
                 cfg.get("kw_action") or "del",
                 1 if cfg.get("flood_enabled") else 0,
                 int(cfg.get("flood_n") or 5), int(cfg.get("flood_m") or 10), int(cfg.get("flood_t") or 30),
                 json.dumps(cfg.get("cmds") or [], ensure_ascii=False),
                 1 if cfg.get("no_forwards") else 0,
                 1 if cfg.get("slow_enabled") else 0, int(cfg.get("slow_sec") or 10),
                 json.dumps(cfg.get("perms") or {}, ensure_ascii=False),
                 cfg.get("set_title") or "", cfg.get("set_desc") or "",
                 cfg.get("executor") or "user", cfg.get("reply_by") or "bot",
                 json.dumps(cfg.get("unbanned_ids") or [], ensure_ascii=False),
                 1 if cfg.get("join_request") else 0, now),
            )
        conn.commit()
        return chat_id
    finally:
        conn.close()


def delete_group(chat_id):
    """移除群配置（同时保留日志，日志留痕）"""
    conn = _conn()
    try:
        conn.execute("DELETE FROM gm_groups WHERE chat_id=?", (chat_id,))
        conn.commit()
    finally:
        conn.close()


# ===================== 日志 =====================
def add_log(chat_id, chat_name, user_id, user_name, content, rule, action, result):
    """写入自动管理日志：同人同规则合并为一条并累计次数，返回累计次数"""
    conn = _conn()
    try:
        uid = user_id or 0
        rule = rule or ""
        row = conn.execute(
            "SELECT times FROM gm_logs WHERE chat_id=? AND user_id=? AND rule=? LIMIT 1",
            (chat_id, uid, rule),
        ).fetchone()
        if row:
            times = int(row[0] or 0) + 1
            conn.execute(
                "UPDATE gm_logs SET times=?, content=?, action=?, result=?, created_at=? "
                "WHERE chat_id=? AND user_id=? AND rule=?",
                (times, (content or "")[:200], action or "", result or "", _now(), chat_id, uid, rule),
            )
        else:
            times = 1
            conn.execute(
                "INSERT INTO gm_logs (chat_id, chat_name, user_id, user_name, content, rule, action, result, created_at, times) "
                "VALUES (?,?,?,?,?,?,?,?,?,?)",
                (chat_id, chat_name or "", uid, user_name or "", (content or "")[:200],
                 rule, action or "", result or "", _now(), 1),
            )
        conn.commit()
        return times
    finally:
        conn.close()


def get_logs(page=1, page_size=20):
    """分页获取自动管理日志（按时间倒序）"""
    conn = _conn()
    try:
        total = conn.execute("SELECT COUNT(*) FROM gm_logs").fetchone()[0]
        page = max(1, int(page or 1))
        page_size = max(1, min(200, int(page_size or 20)))
        rows = conn.execute(
            "SELECT * FROM gm_logs ORDER BY id DESC LIMIT ? OFFSET ?",
            (page_size, (page - 1) * page_size),
        ).fetchall()
        return {"list": [dict(r) for r in rows], "total": total, "page": page, "page_size": page_size}
    finally:
        conn.close()


def clear_logs():
    """清空全部自动管理日志"""
    conn = _conn()
    try:
        conn.execute("DELETE FROM gm_logs")
        conn.commit()
    finally:
        conn.close()
