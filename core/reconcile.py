# openbot\core\reconcile.py
"""
[FIX-20261212-R6] 启动对账：把"数据库记录"和"磁盘文件"对一次账。

为什么需要：SQLite 事务管不到文件系统。下面这些情况一崩溃就会出现，而且越跑越乱：
  - 任务记录是"已完成"，磁盘上文件其实不存在（改名后崩溃 / 被误删）；
  - 磁盘上有 .temp / .partN 残片，但对应任务已经完成/取消，永远不会再被用到；
  - 一个任务还在下载中，它的 .temp 不能删（重启要靠它续传）。

本模块只做两件事，都是"只读 + 只清临时文件"：
  1) 抽查"已完成但文件缺失"的记录，写日志 + 落一份统计（不改任务状态，避免把用户删掉的文件重新拉回来）；
  2) 清掉超过 24 小时、且不属于任何进行中任务的 .temp / .partN 残片。
不删正式文件、不改数据库里的任务状态。
"""
import asyncio
import json
import logging
import os
import re
import time

logger = logging.getLogger(__name__)

_ORPHAN_MIN_AGE = 24 * 3600          # 残片保留 24 小时再清（够重启续传用）
_ACTIVE_TASK_STATUS = (0, 1)         # TASK_PENDING / TASK_DOWNLOADING
_INVALID = re.compile(r'[\\/:*?"<>|\r\n\t]+')


def _report_path():
    from core.database import DATA_DIR
    return os.path.join(DATA_DIR, "reconcile-last.json")


def _iter_dir_files(root):
    for dirpath, _dirnames, filenames in os.walk(root):
        for fn in filenames:
            yield os.path.join(dirpath, fn)


def _reconcile_sync():
    from core.database import DOWNLOAD_DIR, DB_PATH, _db_conn

    summary = {"ts": time.strftime("%Y-%m-%d %H:%M:%S"), "done_missing": 0,
               "orphan_removed": 0, "orphan_kept": 0, "checked": 0}
    conn = _db_conn()
    try:
        # ---- 1) 已完成但文件不在 ----
        rows = conn.execute(
            "SELECT t.jid, t.chat_id, t.chat_name, t.file_name FROM tasks t "
            "JOIN jobs j ON j.jid = t.jid "
            "WHERE t.status=2 AND j.status NOT IN (5,6) LIMIT 200000"
        ).fetchall()
        missing = []
        for _jid, chat_id, chat_name, file_name in rows:
            summary["checked"] += 1
            if not file_name:
                continue
            safe_chat = _INVALID.sub("_", str(chat_name or chat_id))
            d = os.path.join(DOWNLOAD_DIR, str(chat_id), safe_chat)
            base, ext = os.path.splitext(_INVALID.sub("_", str(file_name)))
            if os.path.exists(os.path.join(d, str(file_name))):
                continue
            # 同名不同大小会被改成 "名字(1).ext"，这里按前缀宽松匹配一次
            try:
                hit = any(fn.startswith(base) and fn.endswith(ext)
                          for fn in os.listdir(d)) if os.path.isdir(d) else False
            except Exception:
                hit = False
            if not hit:
                missing.append(f"{chat_name or chat_id}/{file_name}")
        summary["done_missing"] = len(missing)
        if missing:
            logger.warning(f"🧾 对账：{len(missing)} 条'已完成'记录在磁盘上找不到文件（前 10 条：{missing[:10]}）")
        else:
            logger.info("🧾 对账：已完成记录与磁盘文件一致")

        # ---- 2) 进行中任务占用的临时文件（这些不能删） ----
        active = set()
        arows = conn.execute(
            "SELECT t.chat_id, t.chat_name, t.file_name FROM tasks t "
            "WHERE t.status IN (0,1) LIMIT 200000"
        ).fetchall()
        for chat_id, chat_name, file_name in arows:
            if not file_name:
                continue
            safe_chat = _INVALID.sub("_", str(chat_name or chat_id))
            base = _INVALID.sub("_", str(file_name))
            p = os.path.join(DOWNLOAD_DIR, str(chat_id), safe_chat, base)
            active.add(p + ".temp")
            active.add(p)
    finally:
        conn.close()

    # ---- 3) 清孤儿残片 ----
    now = time.time()
    removed = 0
    kept = 0
    if os.path.isdir(DOWNLOAD_DIR):
        for path in _iter_dir_files(DOWNLOAD_DIR):
            if not (path.endswith(".temp") or re.search(r"\.part\d+$", path)):
                continue
            if path in active or re.sub(r"\.part\d+$", "", path) in active:
                kept += 1
                continue
            try:
                if now - os.path.getmtime(path) < _ORPHAN_MIN_AGE:
                    kept += 1
                    continue
                os.remove(path)
                removed += 1
            except Exception as e:
                logger.debug(f"清理残片失败 {path}: {e}")
                kept += 1
    summary["orphan_removed"] = removed
    summary["orphan_kept"] = kept
    if removed:
        logger.info(f"🧹 对账：清理 {removed} 个超过 24h 的孤儿残片（保留 {kept} 个可能在续传的）")

    try:
        os.makedirs(os.path.dirname(_report_path()), exist_ok=True)
        from core.atomic_io import atomic_write_text
        atomic_write_text(_report_path(), json.dumps(summary, ensure_ascii=False, indent=2))
    except Exception:
        pass
    return summary


async def startup_reconcile():
    """启动后在后台线程里跑一次对账，不阻塞事件循环。"""
    try:
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, _reconcile_sync)
    except Exception as e:
        logger.warning(f"⚠️ 启动对账失败（不影响运行）: {e}")
        return None
