# -*- coding: utf-8 -*-
"""
扫描相关接口（主进程内，直接读数据库）
重构后群文件数据统一在 data/media_cache.db（group_files / group_stats），
不再是旧的 gfiles.db。
"""
import os
import sqlite3
import logging

from core.database import DATA_DIR

logger = logging.getLogger(__name__)

DB_PATH = os.path.join(DATA_DIR, "media_cache.db")


def _conn():
    conn = sqlite3.connect(DB_PATH, timeout=30)  # FIX-20261201-C
    conn.row_factory = sqlite3.Row
    return conn


def get_scan_status(chat_id):
    """获取扫描进度：读 group_stats（图/视/文）与 group_files 文件数"""
    try:
        conn = _conn()
        try:
            stats = conn.execute("SELECT * FROM group_stats WHERE chat_id=?", (chat_id,)).fetchone()
            files = conn.execute("SELECT COUNT(*) AS cnt FROM group_files WHERE chat_id=?", (chat_id,)).fetchone()
        finally:
            conn.close()
        return {
            "chat_id": chat_id,
            "group": dict(stats) if stats else None,
            "file_count": files["cnt"] if files else 0,
            "photo": stats["photo"] if stats else 0,
            "video": stats["video"] if stats else 0,
            "audio": stats["audio"] if stats else 0,
            "file": stats["file"] if stats else 0,
            "scan_complete": stats["scan_complete"] if stats else 0,
        }
    except Exception as e:
        logger.error("获取扫描进度失败: %s", e)
        return {"error": str(e)}


def get_scan_files(chat_id, limit=50):
    """获取扫描结果：读 group_files 文件列表"""
    try:
        conn = _conn()
        try:
            cols = [r[1] for r in conn.execute("PRAGMA table_info(group_files)")]
            rows = conn.execute(
                "SELECT * FROM group_files WHERE chat_id=? ORDER BY msg_id DESC LIMIT ?", (chat_id, limit)
            ).fetchall()
        finally:
            conn.close()
        files = [dict(r) for r in rows]
        return {"chat_id": chat_id, "columns": cols, "files": files, "returned_count": len(files)}
    except Exception as e:
        logger.error("获取扫描结果失败: %s", e)
        return {"error": str(e)}
