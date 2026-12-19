# -*- coding: utf-8 -*-
"""主进程上下文：供 web 逻辑直接调用 bot 的 manager / 事件循环。

架构重构后，web 与 bot 同进程。logic 写完 web_requests 后调用 trigger() 立即执行，
不再依赖"每5秒轮询"的跨进程桥。web_requests 仍作前端状态查询表，但不作为执行触发器。
"""
import asyncio

_manager = None
_loop = None
_running = False


def setup(manager):
    """启动时由 gfiles_manager.register 注入主进程 manager（含 loop / mtproto_client）。"""
    global _manager, _loop
    _manager = manager
    # [FIX-20261024-D-16] 弃用 asyncio.get_event_loop()（3.10+ 告警），优先用 manager.loop
    _loop = getattr(manager, "loop", None)
    # 注册gfiles的drain函数到core.context（core统一调度，不再跨插件调用）
    from core.context import register_drain_hook
    register_drain_hook(_drain)
    # 🚨 确保共享缓存库（media_cache.db）建表存在：清空 data 后重启即自动重建，
    #    否则 group_files/group_stats 表缺失，群文件统计（scan_group_stats）会报
    #    "no such table: group_stats"。init_db() 幂等，重复调用无副作用。
    try:
        from core import media_cache
        media_cache.init_db()
    except Exception:
        pass


def get_manager():
    return _manager


def _pending_count():
    """当前待处理（status=0）的 web_requests 数量"""
    try:
        from features.gfiles import db as _gdb
        conn = _gdb._db_conn()
        n = conn.execute("SELECT COUNT(*) FROM web_requests WHERE status=0").fetchone()[0]
        conn.close()
        return int(n)
    except Exception:
        return 0


def _promote_pending_count():
    """当前待处理（status=0）的 promote_tasks 数量（promote 任务在独立表，不占 web_requests）"""
    try:
        from features.gfiles import promote_db as _pdb
        conn = _pdb._conn()
        n = conn.execute("SELECT COUNT(*) FROM promote_tasks WHERE status=0").fetchone()[0]
        conn.close()
        return int(n)
    except Exception:
        return 0


def _total_pending():
    """web_requests + promote_tasks 的待处理总数（drain 是否继续的依据）"""
    return _pending_count() + _promote_pending_count()


def trigger():
    """web 请求创建后立即触发一次执行（非轮询：有任务就执行）。
    改成调用core.context.trigger()，core统一调度所有插件的drain函数。"""
    from core.context import trigger as _core_trigger
    _core_trigger()


async def _drain(manager=None):
    """在主事件循环上处理待处理请求，直到排空或无推进（上限防死循环）。"""
    global _running
    if _running:
        return
    _running = True
    try:
        mgr = manager or _manager
        for _ in range(60):
            before = _total_pending()
            if before <= 0:
                break
            await _run_consumers(mgr)
            after = _total_pending()
            if after >= before:
                # 本轮未推进（如扫描被 _scan_busy 锁阻塞）：由任务完成回调再次 trigger
                break
        # 兜底：循环结束后仍有 pending（如 drain 运行期间新写入的请求被 _running 吞掉），
        # 稍后再跑一轮，确保不遗留
        if _total_pending() > 0:
            try:
                asyncio.get_running_loop().call_later(0.5, lambda: asyncio.ensure_future(_drain(mgr)))
            except Exception:
                pass
    finally:
        _running = False


async def _run_consumers(mgr):
    # [FIX-20261212-R5] 原来四段都是 `except Exception: pass`：
    #   任一段抛错 → 页面上的请求永远停在"处理中"，日志里一条痕迹都没有，只能靠猜。
    #   现在：① 异常必须落 ERROR 日志（带堆栈）；② 顺手把这一段正在处理的最老一条请求
    #   置为失败终态，页面不再假卡"处理中"。
    import logging
    _log = logging.getLogger(__name__)

    # 扫描类（scan/scan_inc/sync_dialogs/get_count）
    try:
        from features.gfiles.group_browse import process_web_requests
        await process_web_requests(mgr)
    except Exception as e:
        _log.error("❌ drain 扫描类消费者异常: %s", e, exc_info=True)
        _fail_oldest_running(("scan", "scan_inc", "sync_dialogs", "get_count"),
                             f"扫描处理异常: {e}")
    # 下载类（download/download_batch/download_link/retry/watch_toggle）
    try:
        from core import web_bridge as _wb
        await _wb.consume_download_requests(mgr)
    except Exception as e:
        _log.error("❌ drain 下载类消费者异常: %s", e, exc_info=True)
        _fail_oldest_running(("download", "download_batch", "download_link", "retry", "watch_toggle"),
                             f"下载请求处理异常: {e}")
    # 统计类（scan_group_stats）
    try:
        from core import web_bridge as _wb2
        await _wb2.consume_stats_concurrent(mgr)
    except Exception as e:
        _log.error("❌ drain 统计类消费者异常: %s", e, exc_info=True)
        _fail_oldest_running(("scan_group_stats",), f"统计请求处理异常: {e}")
    # 推广类（promote_tasks）
    try:
        from features.gfiles import promote_manager as _pm
        await _pm.process_promote(mgr)
    except Exception as e:
        _log.error("❌ drain 推广类消费者异常: %s", e, exc_info=True)
        _fail_oldest_promote(f"推广任务处理异常: {e}")


def _fail_oldest_running(types, reason):
    """把指定类型里最老的一条 RUNNING 请求置为 FAILED（只在消费者整体抛错时调用一次）。"""
    try:
        from features.gfiles import db as _gdb
        from core.database import _now
        conn = _gdb._db_conn()
        try:
            marks = ",".join("?" * len(types))
            row = conn.execute(
                f"SELECT id FROM web_requests WHERE status=1 AND type IN ({marks}) "
                "ORDER BY updated_at ASC LIMIT 1", types
            ).fetchone()
            if row:
                conn.execute(
                    "UPDATE web_requests SET status=3, result=?, updated_at=? WHERE id=? AND status=1",
                    (reason[:200], _now(), row[0]),
                )
                conn.commit()
        finally:
            conn.close()
    except Exception:
        pass


def _fail_oldest_promote(reason):
    """把 promote_tasks 里最老的一条执行中任务置为失败终态。"""
    try:
        from features.gfiles import promote_db as _pdb
        conn = _pdb._conn()
        try:
            row = conn.execute(
                "SELECT id FROM promote_tasks WHERE status=1 ORDER BY updated_at ASC LIMIT 1"
            ).fetchone()
            if row:
                conn.execute(
                    "UPDATE promote_tasks SET status=3, result=?, updated_at=? WHERE id=? AND status=1",
                    (reason[:200], _pdb._now(), row[0]),
                )
                conn.commit()
        finally:
            conn.close()
    except Exception:
        pass
