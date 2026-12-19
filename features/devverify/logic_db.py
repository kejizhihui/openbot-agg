# -*- coding: utf-8 -*-
"""
数据库相关接口（只读）
"""
import os
import sqlite3
import logging

from core.database import DATA_DIR

logger = logging.getLogger(__name__)

DB_DIR = DATA_DIR

# 允许查询的数据库白名单
ALLOWED_DBS = {
    "download_tasks": "download_tasks.db",
    "promote": "promote.db",
    "group_manage": "group_manage.db",
    "media_cache": "media_cache.db",
    "look": "look.db",
}


def get_tables():
    """获取所有表"""
    result = {}
    for name, db_file in ALLOWED_DBS.items():
        db_path = os.path.join(DB_DIR, db_file)
        if not os.path.exists(db_path):
            continue
        try:
            conn = sqlite3.connect(db_path, timeout=30)  # FIX-20261201-C
            cur = conn.cursor()
            cur.execute("SELECT name FROM sqlite_master WHERE type='table'")
            tables = [r[0] for r in cur.fetchall()]
            result[name] = tables
            conn.close()
        except Exception as e:
            result[name] = f"错误: {e}"
    return result


def get_table_data(table, limit=10):
    """获取表数据"""
    # 找数据库
    db_name = None
    db_file = None
    for name, f in ALLOWED_DBS.items():
        db_path = os.path.join(DB_DIR, f)
        if not os.path.exists(db_path):
            continue
        # [FIX-20261024-C-20] try/finally 防异常分支连接泄漏
        conn = None
        try:
            conn = sqlite3.connect(db_path, timeout=30)  # FIX-20261201-C
            cur = conn.cursor()
            cur.execute("SELECT name FROM sqlite_master WHERE type='table' AND name=?", (table,))
            if cur.fetchone():
                db_name = name
                db_file = f
                break
        except Exception:
            pass
        finally:
            if conn:
                conn.close()

    if not db_name:
        return {"error": f"表 {table} 不存在"}

    conn = None
    try:
        conn = sqlite3.connect(os.path.join(DB_DIR, db_file), timeout=30)  # FIX-20261201-C
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()
        cur.execute(f"SELECT * FROM {table} LIMIT ?", (limit,))
        rows = [dict(r) for r in cur.fetchall()]
        return {
            "db": db_name,
            "table": table,
            "count": len(rows),
            "rows": rows,
        }
    except Exception as e:
        return {"error": str(e)}
    finally:
        if conn:
            conn.close()


def query_db(sql):
    """执行查询（只读）"""
    sql = (sql or "").strip()
    if not sql:
        return {"error": "SQL 为空"}
    # [FIX-20261202-R10] 只读收口：原来是"开头是 SELECT 就放行"，
    #   sqlite3 虽然会拒多语句，但 SELECT 里的 ATTACH / PRAGMA / 写函数口径没堵。
    #   现在额外禁：分号（多语句）、ATTACH/DETACH/PRAGMA/VACUUM、写关键字。
    sql_upper = sql.upper()
    if not sql_upper.startswith("SELECT"):
        return {"error": "只允许 SELECT 查询"}
    if ";" in sql.rstrip().rstrip(";"):
        return {"error": "一次只允许一条语句（不要用分号拼接）"}
    for _kw in (" ATTACH ", " DETACH ", " PRAGMA ", " VACUUM ", " INSERT ", " UPDATE ",
                " DELETE ", " REPLACE ", " DROP ", " CREATE ", " ALTER ", " LOAD_EXTENSION"):
        if _kw in " " + sql_upper + " ":
            return {"error": f"只读查询不允许 {_kw.strip()}"}
    if "REGEXP" in sql_upper:
        return {"error": "不允许 REGEXP 查询"}

    # [FIX-20261024-C-08] 表名白名单：仅允许查询已知业务表，防止 AI 查询系统表或任意表
    _ALLOWED_TABLES = {"jobs", "tasks", "promote_tasks", "promote_sends", "group_chats",
                       "group_members", "media_cache", "devverify_requests", "look_requests",
                       "digest_index"}
    import re as _re
    _tables_in_sql = set(m.group(1).lower() for m in _re.finditer(r'(?:FROM|JOIN)\s+([a-zA-Z_]\w*)', sql_upper))
    for _t in _tables_in_sql:
        if _t not in _ALLOWED_TABLES:
            return {"error": f"表 '{_t}' 不在白名单内，禁止查询"}  # [FIX-20261202-R10] 原实现这里少了括号，会直接抛 TypeError

    # [FIX-20261024-C-08] 强制 LIMIT 100：无 LIMIT 的 SELECT 包一层，防大表全量读入内存
    if "LIMIT" not in sql_upper:
        sql = sql.rstrip().rstrip(";") + " LIMIT 100"

    # 找数据库（逐个库试；失败时把第一个真实错误带回去，别只回"查询失败"）
    _last_err = None
    for name, db_file in ALLOWED_DBS.items():
        db_path = os.path.join(DB_DIR, db_file)
        if not os.path.exists(db_path):
            continue
        conn = None
        try:
            conn = sqlite3.connect(db_path, timeout=30)  # FIX-20261201-C
            conn.row_factory = sqlite3.Row
            cur = conn.cursor()
            cur.execute(sql)
            rows = [dict(r) for r in cur.fetchall()]
            return {
                "db": name,
                "sql": sql,
                "count": len(rows),
                "rows": rows,
            }
        except Exception as e:
            if _last_err is None:
                _last_err = str(e)
            continue
        finally:
            if conn:
                conn.close()

    return {"error": f"查询失败：{_last_err}" if _last_err else "查询失败（没有可用数据库）"}
