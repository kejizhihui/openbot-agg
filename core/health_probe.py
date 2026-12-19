# -*- coding: utf-8 -*-
"""core/health_probe.py —— 共用体检读数（“体温计”）

只负责取数，不下结论：磁盘剩多少、任务堵几个、MTProto 通不通、内存剩多少。
阈值和“要不要告警”留在调用方：
  - features/devverify/self_check.py（每 15 分钟自动巡检、异常私聊管理员）
  - tmp_plugins/health/plugin.py（/health 手动体检）

这样两处读到的是同一组数字，不会再出现“一个说够、一个说不够”。

[2026-12-07] 新增。群晖 DSM6 内核 3.10 的 /proc/meminfo 没有 MemAvailable，
             probe_mem() 用 MemFree+Buffers+Cached 兜底（这个坑在 health 里踩过）。
"""
import logging

logger = logging.getLogger(__name__)


def probe_disk(path=None):
    """磁盘读数。path 为空时用 core.database.DATA_DIR。
    返回 {ok, path, total, used, free, free_ratio}；失败时 {ok: False, error}"""
    p = path
    if not p:
        try:
            from core.database import DATA_DIR
            p = DATA_DIR
        except Exception:
            p = "/app/data"
    try:
        import shutil
        t, u, f = shutil.disk_usage(p)
    except Exception as e:
        return {"ok": False, "path": p, "error": str(e)}
    return {"ok": True, "path": p, "total": t, "used": u, "free": f,
            "free_ratio": (f / float(t)) if t else 0.0}


def probe_jobs():
    """下载任务读数。返回 {ok, downloading, pending, listening}"""
    try:
        from core.database import (list_jobs, JOB_DOWNLOADING, JOB_PENDING,
                                   JOB_WAIT_DL, JOB_LISTENING)
        n_dl = len(list_jobs(status_filter=JOB_DOWNLOADING) or [])
        n_pen = len(list_jobs(status_filter=JOB_PENDING) or []) + \
            len(list_jobs(status_filter=JOB_WAIT_DL) or [])
        n_li = len(list_jobs(status_filter=JOB_LISTENING) or [])
        return {"ok": True, "downloading": n_dl, "pending": n_pen, "listening": n_li}
    except Exception as e:
        return {"ok": False, "error": str(e), "downloading": 0, "pending": 0, "listening": 0}


async def probe_mtproto(manager):
    """MTProto 就绪读数。返回 {ok, ready, error}；未初始化视为 ready=False"""
    try:
        client = getattr(manager, "mtproto_client", None)
        if not client:
            return {"ok": True, "ready": False, "error": "MTProto 未初始化"}
        ready = bool(await client.ensure_ready())
        return {"ok": True, "ready": ready, "error": "" if ready else "MTProto 未就绪或未登录"}
    except Exception as e:
        return {"ok": False, "ready": False, "error": "MTProto 检查异常: %s" % e}


def probe_mem():
    """内存读数。返回 {ok, total, available, fallback}；fallback=True 表示老内核无 MemAvailable"""
    kv = {}
    try:
        with open("/proc/meminfo") as f:
            for line in f:
                parts = line.split()
                if len(parts) >= 2 and parts[0].endswith(":"):
                    try:
                        kv[parts[0].rstrip(":")] = int(parts[1]) * 1024
                    except ValueError:
                        pass
    except Exception as e:
        return {"ok": False, "total": 0, "available": 0, "fallback": True, "error": str(e)}
    total = kv.get("MemTotal", 0)
    avail = kv.get("MemAvailable", 0)
    fallback = False
    if not avail:
        fallback = True
        avail = kv.get("MemFree", 0) + kv.get("Buffers", 0) + kv.get("Cached", 0)
    return {"ok": True, "total": total, "available": avail, "fallback": fallback}
