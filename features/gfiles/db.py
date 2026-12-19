# -*- coding: utf-8 -*-
# features/gfiles/db.py — look.db（web_requests / dialogs / system_status）访问辅助模块。
#
# 注意：推广配置/任务库在独立的 features/gfiles/promote_db.py（promote.db）。
#       本文件只负责 look.db 的通用连接与查询（web 逻辑层、群文件、群管理共用），
#       不再包含任何 promote 库逻辑（旧版把 promote_db 内容复制在此，属冗余死代码，已清理）。
import sqlite3
import os

# [FIX-20261024-D-15] 已删除死常量 BASE_DIR（0 使用）
from core.database import LOOK_DB_PATH


from core.database import _now


def _db_conn():
    """连接 look.db（WAL + busy_timeout + 自动建目录）。"""
    os.makedirs(os.path.dirname(LOOK_DB_PATH), exist_ok=True)
    conn = sqlite3.connect(LOOK_DB_PATH, timeout=30)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=8000")
        conn.execute("PRAGMA synchronous=NORMAL")
    except Exception:
        pass
    return conn


def query_db(sql, params=()):
    """通用查询 look.db（web_requests / dialogs 表）。返回 dict 行列表；异常/无表返回 []。
    兼容 logic_gm / logic_admin 等 web 逻辑层的查询调用（重构后保留）。"""
    try:
        conn = _db_conn()
        rows = conn.execute(sql, params).fetchall()
        conn.close()
        return [dict(r) for r in rows]
    except Exception:
        return []


def set_status(key, value):
    """写入系统状态键值（如 mtproto_status，供 Web 提示登录状态）。表不存在则自动创建。"""
    try:
        conn = _db_conn()
        conn.execute(
            "CREATE TABLE IF NOT EXISTS system_status (key TEXT PRIMARY KEY, value TEXT, updated_at TEXT)"
        )
        conn.execute(
            "INSERT OR REPLACE INTO system_status(key, value, updated_at) VALUES(?,?,?)",
            (key, value, _now()),
        )
        conn.commit()
        conn.close()
    except Exception:
        pass
