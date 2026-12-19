# -*- coding: utf-8 -*-
"""
转发相关接口（主进程内，直接读数据库）
"""
import os
import sqlite3
import logging

from core.database import DATA_DIR

logger = logging.getLogger(__name__)

DB_PATH = os.path.join(DATA_DIR, "promote.db")


def list_promote_tasks():
    """获取转发任务列表"""
    try:
        conn = sqlite3.connect(DB_PATH, timeout=30)  # FIX-20261201-C
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()

        cur.execute("""
            SELECT * FROM promote_tasks 
            ORDER BY id DESC 
            LIMIT 20
        """)

        result = []
        for row in cur.fetchall():
            result.append(dict(row))

        conn.close()
        return result
    except Exception as e:
        logger.error(f"获取转发任务列表失败: {e}")
        return {"error": str(e)}


def get_promote_detail(task_id):
    """获取转发任务详情"""
    try:
        conn = sqlite3.connect(DB_PATH, timeout=30)  # FIX-20261201-C
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()

        # 看任务
        cur.execute("SELECT * FROM promote_tasks WHERE id=?", (task_id,))
        task = cur.fetchone()
        if not task:
            return {"error": f"任务 {task_id} 不存在"}

        task_dict = dict(task)

        conn.close()
        return task_dict
    except Exception as e:
        logger.error(f"获取转发任务详情失败: {e}")
        return {"error": str(e)}


def get_promote_sends(task_id):
    """获取发送记录"""
    try:
        conn = sqlite3.connect(DB_PATH, timeout=30)  # FIX-20261201-C
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()

        cur.execute("""
            SELECT * FROM promote_sends 
            WHERE task_id=? 
            ORDER BY id
        """, (task_id,))

        sends = []
        for row in cur.fetchall():
            sends.append(dict(row))

        conn.close()
        return {
            "task_id": task_id,
            "send_count": len(sends),
            "sends": sends,
        }
    except Exception as e:
        logger.error(f"获取发送记录失败: {e}")
        return {"error": str(e)}
