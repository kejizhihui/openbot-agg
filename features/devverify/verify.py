# -*- coding: utf-8 -*-
"""
自动验证模块（主进程内，直接读数据库）
"""
import os
import sqlite3
import logging

from core.database import DATA_DIR, DOWNLOAD_DIR

logger = logging.getLogger(__name__)

DB_PATH = os.path.join(DATA_DIR, "promote.db")
DOWNLOAD_DIR = DOWNLOAD_DIR


def verify_download_task(task_id):
    """验证下载任务"""
    try:
        conn = sqlite3.connect(os.path.join(DATA_DIR, "download_tasks.db"), timeout=30)  # FIX-20261201-C
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()

        cur.execute("SELECT * FROM jobs WHERE jid=?", (task_id,))
        job = cur.fetchone()
        if not job:
            return {"task_id": task_id, "all_ok": False, "issues": ["任务不存在"]}

        job_dict = dict(job)

        # 读文件列表
        cur.execute("""
            SELECT * FROM tasks 
            WHERE jid=? 
            ORDER BY tid
        """, (task_id,))

        files = [dict(r) for r in cur.fetchall()]
        conn.close()

        expected_total = job_dict.get("scan_identified", len(files))
        actual_completed = sum(1 for f in files if f.get("status") == 2)

        issues = []

        # 检查文件在不在下载目录
        chat_id = str(job_dict.get("source", ""))
        download_files = []
        chat_dir = os.path.join(DOWNLOAD_DIR, chat_id)
        if os.path.exists(chat_dir):
            for root, dirs, filenames in os.walk(chat_dir):
                for fn in filenames:
                    download_files.append(fn)

        # 对比
        if actual_completed < len(files):
            issues.append(f"只完成了 {actual_completed}/{len(files)} 个文件")

        return {
            "task_id": task_id,
            "expected_total": expected_total,
            "actual_files": len(files),
            "completed_files": actual_completed,
            "download_dir_exists": os.path.exists(chat_dir),
            "download_dir_file_count": len(download_files),
            "all_ok": len(issues) == 0,
            "issues": issues,
        }
    except Exception as e:
        logger.error(f"验证下载任务失败: {e}")
        return {"task_id": task_id, "all_ok": False, "issues": [str(e)]}


def verify_scan_result(chat_id):
    """验证扫描结果"""
    try:
        conn = sqlite3.connect(os.path.join(DATA_DIR, "media_cache.db"), timeout=30)  # FIX-20261201-C
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()

        issues = []
        result = {
            "chat_id": chat_id,
        }

        # 群文件统计（重构后数据在 media_cache.group_stats / group_files）
        stats = cur.execute("SELECT * FROM group_stats WHERE chat_id=?", (chat_id,)).fetchone()
        if stats:
            result["group"] = dict(stats)
        files = cur.execute("SELECT COUNT(*) AS cnt FROM group_files WHERE chat_id=?", (chat_id,)).fetchone()
        result["file_count"] = files["cnt"] if files else 0

        conn.close()

        return {
            **result,
            "all_ok": len(issues) == 0,
            "issues": issues,
        }
    except Exception as e:
        logger.error(f"验证扫描结果失败: {e}")
        return {"chat_id": chat_id, "all_ok": False, "issues": [str(e)]}


def verify_promote_task(task_id):
    """验证转发任务"""
    try:
        # 读任务状态
        conn = sqlite3.connect(DB_PATH, timeout=30)  # FIX-20261201-C
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()

        cur.execute("SELECT * FROM promote_tasks WHERE id=?", (task_id,))
        task = cur.fetchone()
        if not task:
            return {"task_id": task_id, "all_ok": False, "issues": ["任务不存在"]}

        task_dict = dict(task)

        # 读发送记录
        cur.execute("""
            SELECT * FROM promote_sends 
            WHERE task_id=? 
            ORDER BY id
        """, (task_id,))

        sends = [dict(r) for r in cur.fetchall()]
        conn.close()

        file_sends = [s for s in sends if s.get("kind") == "file"]
        promo_sends = [s for s in sends if s.get("kind") == "promo"]

        expected_files = task_dict.get("total", 0)
        expected_promo = task_dict.get("promo_count", 0)

        issues = []

        # 对比文件数量
        if len(file_sends) != expected_files:
            issues.append(f"文件数量不对: 期望 {expected_files}, 实际 {len(file_sends)}")

        # 对比推广数量
        if len(promo_sends) != expected_promo:
            issues.append(f"推广数量不对: 期望 {expected_promo}, 实际 {len(promo_sends)}")

        # 检查发送顺序
        order_correct = True
        for i, s in enumerate(sends):
            if s.get("kind") == "promo":
                if i == 0 or sends[i-1].get("kind") != "file":
                    order_correct = False
                    break

        if not order_correct:
            issues.append("发送顺序不对")

        return {
            "task_id": task_id,
            "expected_files": expected_files,
            "actual_files": len(file_sends),
            "expected_promo": expected_promo,
            "actual_promo": len(promo_sends),
            "order_correct": order_correct,
            "all_ok": len(issues) == 0,
            "issues": issues,
        }
    except Exception as e:
        logger.error(f"验证转发任务失败: {e}")
        return {"task_id": task_id, "all_ok": False, "issues": [str(e)]}
