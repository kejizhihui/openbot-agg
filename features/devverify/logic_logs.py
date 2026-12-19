# -*- coding: utf-8 -*-
"""
日志相关接口
"""
import os
import logging
from datetime import datetime, timedelta

from core.database import BASE_DIR

logger = logging.getLogger(__name__)

LOG_DIR = os.path.join(BASE_DIR, "logs")


def get_logs(since="10m", keyword=None):
    """查日志"""
    try:
        # [FIX-20261024-C-10] since 参数原计算后从未引用，现按行首时间戳过滤
        # 解析时间
        minutes = 10
        if since.endswith("m"):
            minutes = int(since[:-1])
        elif since.endswith("h"):
            minutes = int(since[:-1]) * 60

        since_time = datetime.now() - timedelta(minutes=minutes)

        # 找日志文件
        log_file = os.path.join(LOG_DIR, "openbot.log")
        if not os.path.exists(log_file):
            # 找最新的日志文件
            files = sorted([f for f in os.listdir(LOG_DIR) if f.endswith(".log")])
            if not files:
                return {"error": "没有日志文件"}
            log_file = os.path.join(LOG_DIR, files[-1])

        # 读日志
        lines = []
        with open(log_file, "r", encoding="utf-8", errors="replace") as f:
            for line in f:
                if keyword and keyword not in line:
                    continue
                # 尝试按行首时间戳过滤（格式如 "2026-10-24 21:36:01"）；
                # 无法解析的行保留（不丢日志）
                ts_str = line[:19]
                try:
                    ts = datetime.strptime(ts_str, "%Y-%m-%d %H:%M:%S")
                    if ts < since_time:
                        continue
                except (ValueError, TypeError):
                    pass  # 行首不是时间戳，保留
                lines.append(line.rstrip())

        return {
            "log_file": log_file,
            "since": since,
            "keyword": keyword,
            "count": len(lines),
            "lines": lines[-100:],  # 最多返回 100 行
        }
    except Exception as e:
        logger.error(f"查日志失败: {e}")
        return {"error": str(e)}


def get_tail_logs(lines=50):
    """最近日志"""
    try:
        log_file = os.path.join(LOG_DIR, "openbot.log")
        if not os.path.exists(log_file):
            files = sorted([f for f in os.listdir(LOG_DIR) if f.endswith(".log")])
            if not files:
                return {"error": "没有日志文件"}
            log_file = os.path.join(LOG_DIR, files[-1])

        with open(log_file, "r", encoding="utf-8", errors="replace") as f:
            all_lines = f.readlines()

        tail = all_lines[-lines:]

        return {
            "log_file": log_file,
            "lines": [l.rstrip() for l in tail],
            "count": len(tail),
        }
    except Exception as e:
        logger.error(f"读最近日志失败: {e}")
        return {"error": str(e)}
