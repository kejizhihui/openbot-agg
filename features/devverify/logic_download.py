# -*- coding: utf-8 -*-
"""
下载相关接口（主进程内，直接读数据库）
"""
import os
import sqlite3
import logging

from core.database import DATA_DIR, DOWNLOAD_DIR

logger = logging.getLogger(__name__)

DB_PATH = os.path.join(DATA_DIR, "download_tasks.db")
DOWNLOAD_DIR = DOWNLOAD_DIR


def list_download_tasks():
    """获取下载任务列表"""
    try:
        conn = sqlite3.connect(DB_PATH, timeout=30)  # FIX-20261201-C
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()

        cur.execute("""
            SELECT j.*, 
                   COUNT(t.tid) as total_files,
                   SUM(CASE WHEN t.status=2 THEN 1 ELSE 0 END) as completed_files,
                   SUM(CASE WHEN t.status=3 THEN 1 ELSE 0 END) as failed_files
            FROM jobs j
            LEFT JOIN tasks t ON j.jid = t.jid
            GROUP BY j.jid
            ORDER BY j.jid DESC
            LIMIT 20
        """)

        result = []
        for row in cur.fetchall():
            result.append(dict(row))

        conn.close()
        return result
    except Exception as e:
        logger.error(f"获取下载任务列表失败: {e}")
        return {"error": str(e)}


def get_download_detail(task_id):
    """获取下载任务详情"""
    # [FIX-20261024-C-20] try/finally 防异常分支连接泄漏
    conn = None
    try:
        conn = sqlite3.connect(DB_PATH, timeout=30)  # FIX-20261201-C
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()

        # 获取任务信息
        cur.execute("SELECT * FROM jobs WHERE jid=?", (task_id,))
        job = cur.fetchone()
        if not job:
            return {"error": f"任务 {task_id} 不存在"}

        job_dict = dict(job)

        # 获取文件列表
        cur.execute("""
            SELECT * FROM tasks
            WHERE jid=?
            ORDER BY tid
            LIMIT 50
        """, (task_id,))

        files = []
        for row in cur.fetchall():
            files.append(dict(row))

        return {
            "job": job_dict,
            "files": files,
            "file_count": len(files),
        }
    except Exception as e:
        logger.error(f"获取下载任务详情失败: {e}")
        return {"error": str(e)}
    finally:
        if conn:
            conn.close()


def get_download_files(chat_id):
    """获取下载目录里的文件"""
    try:
        chat_dir = os.path.join(DOWNLOAD_DIR, str(chat_id))
        if not os.path.exists(chat_dir):
            return {
                "chat_id": chat_id,
                "dir": chat_dir,
                "exists": False,
                "files": [],
                "total_files": 0,
                "total_size_mb": 0,
            }

        files = []
        total_size = 0

        for root, dirs, filenames in os.walk(chat_dir):
            for fn in filenames:
                fp = os.path.join(root, fn)
                size = os.path.getsize(fp)
                rel_path = os.path.relpath(fp, chat_dir)
                files.append({
                    "path": rel_path,
                    "size_mb": round(size / 1024 / 1024, 2),
                })
                total_size += size

        return {
            "chat_id": chat_id,
            "dir": chat_dir,
            "exists": True,
            "files": files[:100],  # 最多返回 100 个
            "total_files": len(files),
            "total_size_mb": round(total_size / 1024 / 1024, 2),
        }
    except Exception as e:
        logger.error(f"获取下载文件失败: {e}")
        return {"error": str(e)}
